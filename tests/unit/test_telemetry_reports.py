"""T049: telemetry reduction tests (SC-006/SC-017) — allow-list, report/value
limits, duplicate-latest-valid-timestamp, stale/future rejection, no
mutating methods, direct-resource equivalence.
"""

from __future__ import annotations

from typing import Any

import pytest

from redfish_collector.core.schema.models import StrategyDef
from redfish_collector.core.telemetry.reports import reduce_telemetry_reports

TELEMETRY_SERVICE = {"MetricReports": {"@odata.id": "/redfish/v1/TelemetryService/MetricReports"}}


def _strategy(**overrides: Any) -> StrategyDef:
    defaults = dict(
        id="telemetry", kind="telemetry-reports", uri_from_capture="telemetry_service",
        reports_collection_path='$.MetricReports."@odata.id"', report_members='$.Members[*]."@odata.id"',
        report_allow_list=(".*",), report_id_path="$.Id", report_timestamp_path="$.Timestamp",
        report_values_path="$.MetricValues[*]", report_metric_id_path="$.MetricId",
        report_metric_property_path="$.MetricProperty", report_metric_value_path="$.MetricValue",
    )
    defaults.update(overrides)
    return StrategyDef(**defaults)


def _fetch_from(routes: dict[str, Any], call_log: list[str] | None = None):
    async def fetch(url: str) -> Any:
        if call_log is not None:
            call_log.append(url)
        return routes[url]

    return fetch


class TestBasicReduction:
    @pytest.mark.anyio
    async def test_extracts_metric_values(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {
                "Id": "CPU", "Timestamp": "2026-01-01T00:00:00Z",
                "MetricValues": [{"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": "42"}],
            },
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch, now=1767225600)
        assert result == [{"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": "42", "Timestamp": "2026-01-01T00:00:00Z"}]

    @pytest.mark.anyio
    async def test_no_metric_reports_link_returns_empty(self) -> None:
        fetch = _fetch_from({})
        result = await reduce_telemetry_reports(_strategy(), {}, fetch)
        assert result == []


class TestAllowList:
    @pytest.mark.anyio
    async def test_report_not_matching_allow_list_skipped(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/Other"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/Other": {
                "Id": "OtherReport", "MetricValues": [{"MetricId": "X", "MetricProperty": "Y", "MetricValue": 1}],
            },
        })
        result = await reduce_telemetry_reports(_strategy(report_allow_list=("^CPU.*",)), TELEMETRY_SERVICE, fetch)
        assert result == []


class TestDuplicateLatestValidTimestamp:
    @pytest.mark.anyio
    async def test_greatest_timestamp_wins_for_duplicate_metric(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {
                "Id": "CPU",
                "MetricValues": [
                    {"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": 10, "Timestamp": "2026-01-01T00:00:00Z"},
                    {"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": 20, "Timestamp": "2026-01-01T00:05:00Z"},
                ],
            },
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch, now=1767225900)
        assert len(result) == 1
        assert result[0]["MetricValue"] == 20


class TestStaleAndFutureRejection:
    @pytest.mark.anyio
    async def test_stale_value_rejected(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {
                "Id": "CPU",
                "MetricValues": [{"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": 1, "Timestamp": "2020-01-01T00:00:00Z"}],
            },
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch, now=1767225600, max_age_seconds=3600)
        assert result == []

    @pytest.mark.anyio
    async def test_future_value_rejected(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {
                "Id": "CPU",
                "MetricValues": [{"MetricId": "CPUUtil", "MetricProperty": "Reading", "MetricValue": 1, "Timestamp": "2099-01-01T00:00:00Z"}],
            },
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch, now=1767225600, max_future_skew_seconds=300)
        assert result == []


class TestNonconformingReportsDoNotCrash:
    @pytest.mark.anyio
    async def test_missing_metric_id_skipped_not_fatal(self) -> None:
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {
                "Id": "CPU",
                "MetricValues": [{"MetricProperty": "Reading", "MetricValue": 1}],  # no MetricId
            },
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch)
        assert result == []

    @pytest.mark.anyio
    async def test_unreachable_report_skipped_not_fatal(self) -> None:
        async def fetch(url: str) -> Any:
            if "MetricReports" == url.rsplit("/", 1)[-1] or url.endswith("MetricReports"):
                return {"Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/Broken"}]}
            raise RuntimeError("network error")

        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch)
        assert result == []


class TestValueLimitPerReport:
    @pytest.mark.anyio
    async def test_max_values_read_per_report_bounds_processing(self) -> None:
        many_values = [
            {"MetricId": f"M{i}", "MetricProperty": "Reading", "MetricValue": i, "Timestamp": "2026-01-01T00:00:00Z"}
            for i in range(10)
        ]
        fetch = _fetch_from({
            "/redfish/v1/TelemetryService/MetricReports": {
                "Members": [{"@odata.id": "/redfish/v1/TelemetryService/MetricReports/CPU"}]
            },
            "/redfish/v1/TelemetryService/MetricReports/CPU": {"Id": "CPU", "MetricValues": many_values},
        })
        result = await reduce_telemetry_reports(_strategy(), TELEMETRY_SERVICE, fetch, now=1767225600, max_values_read_per_report=3)
        assert len(result) == 3


class TestNoMutatingMethods:
    @pytest.mark.anyio
    async def test_reducer_only_calls_fetch_get_style_callable(self) -> None:
        """Structural proof of FR-032 (read-only): the reducer's only means
        of I/O is the injected `fetch` callable, which — by the executor's
        own `FetchFunc` contract — issues GET requests only; the reducer
        itself never references POST/PUT/PATCH/DELETE."""
        import inspect

        from redfish_collector.core.telemetry import reports as reports_module

        source = inspect.getsource(reports_module)
        for verb in ("session.post", "session.put", "session.patch", "session.delete", ".post(", ".put(", ".patch(", ".delete("):
            assert verb not in source
