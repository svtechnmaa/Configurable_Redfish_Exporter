"""Exporter-composed URI normalization and resource-scoped HTTP failure
isolation for Slow-lane resources.

Production (2026-12-10, profile2): a BMC returned the chassis member link
`/redfish/v1/Chassis/1/`; the vendor schema's `{{ chassis_uri }}/NetworkAdapters`
then requested `/redfish/v1/Chassis/1//NetworkAdapters`, got HTTP 404, and
the 404 (`RequestExecutionError`, not an `ExecutorError`) bypassed strategy
fallback and optional-resource omission, failing the whole Slow lane.

Unit level only (synthetic fetch callables; no network, no BMC). The
end-to-end fixture-transport reproduction lives in
`tests/contract/test_slow_resource_isolation.py`.
"""
from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from aiohttp import ClientConnectorError, ClientResponseError
from aiohttp.client_reqrep import RequestInfo
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from redfish_collector.core.schema import executor as executor_module
from redfish_collector.core.schema.bootstrap import discover_bootstrap
from redfish_collector.core.schema.executor import ExecutorError, _resolve_uri, execute_resource
from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.models import ResourceDef, StrategyDef
from redfish_collector.core.schema.pipeline import TargetSelectionError, collect_v2_resources
from redfish_collector.core.security.redaction import RedactingFilter, safe_exception_summary
from redfish_collector.core.security.same_target import SameTargetViolation, ResponseTooLargeError, validate_same_target_url
from redfish_collector.core.targets import cycle_callbacks
from redfish_collector.core.targets.request_execution import DeadlineExceededError, RequestExecutionError

HOST = "192.0.2.55"
COMMON_YML = Path(__file__).parents[2] / "src/redfish_collector/core/templates/schemas/Common.yml"


def _http_error(status: int, path: str) -> RequestExecutionError:
    """The exact shape `bounded_fetch` raises for a non-retryable status:
    `RequestExecutionError(safe summary) from ClientResponseError`."""
    url = URL(f"https://{HOST}{path}")
    info = RequestInfo(url, "GET", CIMultiDictProxy(CIMultiDict()), url)
    cause = ClientResponseError(info, (), status=status, message="fixture status")
    try:
        raise RequestExecutionError(safe_exception_summary(cause)) from cause
    except RequestExecutionError as exc:
        return exc


def _exhausted_error(status: int, path: str) -> RequestExecutionError:
    """`bounded_fetch`'s retries-exhausted shape for a retryable status."""
    inner = _http_error(status, path).__cause__
    try:
        raise RequestExecutionError(f"exhausted 3 attempt(s): {safe_exception_summary(inner)}") from inner
    except RequestExecutionError as exc:
        return exc


class Transport:
    """Synthetic transport: path -> body, or path -> exception instance."""

    def __init__(self, routes: dict[str, Any]) -> None:
        self.routes = routes
        self.requested: list[str] = []

    async def __call__(self, url: str) -> Any:
        self.requested.append(url)
        value = self.routes.get(url)
        if value is None:
            raise _http_error(404, url)
        if isinstance(value, BaseException):
            raise value
        return value


def _scoped(fetch):
    adapter = getattr(cycle_callbacks, "resource_scoped_fetch", None)
    if adapter is None:
        pytest.fail("cycle_callbacks.resource_scoped_fetch (Slow resource fetch adapter) is not implemented")
    return adapter(fetch)


def _template(uri: str, **context: Any) -> str:
    return _resolve_uri(StrategyDef(id="s", kind="object", uri_template=uri), context=context, resource_raw_by_name={})


# ---------------------------------------------------------------------------
# A. URI template normalization
# ---------------------------------------------------------------------------


class TestTemplateUriNormalization:
    @pytest.mark.parametrize("template,context,expected", [
        # 1. captured chassis_uri with a trailing slash (the production case)
        ("{{ chassis_uri }}/NetworkAdapters", {"chassis_uri": "/redfish/v1/Chassis/1/"}, "/redfish/v1/Chassis/1/NetworkAdapters"),
        # 2. no trailing slash: unchanged
        ("{{ chassis_uri }}/NetworkAdapters", {"chassis_uri": "/redfish/v1/Chassis/1"}, "/redfish/v1/Chassis/1/NetworkAdapters"),
        # 3. several duplicate separators
        ("{{ system_uri }}//Memory", {"system_uri": "/redfish/v1/Systems/1/"}, "/redfish/v1/Systems/1/Memory"),
        ("/redfish/v1/Systems/1///Memory", {}, "/redfish/v1/Systems/1/Memory"),
        # 4. absolute https URL: scheme `//` kept, path collapsed
        ("https://host/redfish/v1//Systems", {}, "https://host/redfish/v1/Systems"),
        # 5. IPv6 authority + port kept verbatim
        ("https://[2001:db8::1]:8443/redfish/v1//Systems", {}, "https://[2001:db8::1]:8443/redfish/v1/Systems"),
        # 6. query containing `//` untouched
        ("/redfish/v1/Systems?filter=a//b", {}, "/redfish/v1/Systems?filter=a//b"),
        ("{{ s }}/Systems?filter=a//b", {"s": "/redfish/v1/"}, "/redfish/v1/Systems?filter=a//b"),
        # 7. percent-encoded separators never decoded; dot segments never resolved
        ("/redfish/v1/Systems/a%2F%2Fb//Memory", {}, "/redfish/v1/Systems/a%2F%2Fb/Memory"),
        ("/redfish/v1/../v1//Systems", {}, "/redfish/v1/../v1/Systems"),
        # 8. existing valid URIs, trailing slash and fragment semantics unchanged
        ("/redfish/v1/Systems/1/", {}, "/redfish/v1/Systems/1/"),
        ("/redfish/v1/Systems/{{ system_id }}", {"system_id": "1"}, "/redfish/v1/Systems/1"),
        ("/redfish/v1/Systems/1#fragment", {}, "/redfish/v1/Systems/1#fragment"),
        ("/redfish/v1//Chassis/1/Thermal#/Fans//0", {}, "/redfish/v1/Chassis/1/Thermal#/Fans//0"),
    ])
    def test_rendered_template_path_is_normalized(self, template, context, expected):
        assert _template(template, **context) == expected

    @pytest.mark.parametrize("template,context", [
        # A protocol-relative / foreign authority stays an authority — never
        # collapsed into a same-host path that would then pass validation.
        ("/{{ x }}", {"x": "/evil.example/redfish/v1"}),
        ("//evil.example//redfish/v1", {}),
        ("https://evil.example//redfish/v1", {}),
        ("https://user:pw@" + HOST + "//redfish/v1", {}),
        ("http://" + HOST + "//redfish/v1", {}),
        ("https://" + HOST + ":8443//redfish/v1", {}),
        ("redfish//v1/Systems", {}),
    ])
    def test_normalization_never_weakens_same_target_containment(self, template, context):
        rendered = _template(template, **context)
        with pytest.raises(SameTargetViolation):
            validate_same_target_url(rendered, canonical_host=HOST)

    @pytest.mark.parametrize("template", [" /redfish//v1/Systems", "/redfish//v1/Sys\ttems", "\x00/redfish//v1"])
    def test_whitespace_or_control_characters_are_never_cleaned_into_a_valid_uri(self, template):
        # `urlsplit` strips these; such a URI must reach validation as rendered.
        assert _template(template) == template

    def test_same_host_rendered_uri_still_validates(self):
        rendered = _template("{{ chassis_uri }}/NetworkAdapters", chassis_uri="/redfish/v1/Chassis/1/")
        assert validate_same_target_url(rendered, canonical_host=HOST) == f"https://{HOST}/redfish/v1/Chassis/1/NetworkAdapters"

    @pytest.mark.anyio
    async def test_child_template_composition_is_normalized(self):
        # 9. a child strategy URI composed from a bootstrap capture and a
        # parent's own capture (FujitsuPRIMERGYRX2540M6 NetworkPorts shape).
        child = ResourceDef(name="Port", strategies=(StrategyDef(
            id="ports", kind="collection", members='$.Members[*]."@odata.id"',
            uri_template="{{ chassis_uri }}/NetworkAdapters/{{ adapter_id }}/NetworkPorts"),))
        adapters = ResourceDef(name="NetworkAdapter", strategies=(StrategyDef(
            id="main", kind="collection", uri_template="{{ chassis_uri }}/NetworkAdapters",
            members='$.Members[*]."@odata.id"', capture={"adapter_id": "$.Id"}, children={"Port": child}),))
        transport = Transport({
            "/redfish/v1/Chassis/1/NetworkAdapters": {"Members": [{"@odata.id": "/redfish/v1/Chassis/1/NetworkAdapters/A/"}]},
            "/redfish/v1/Chassis/1/NetworkAdapters/A/": {"Id": "A/"},
            "/redfish/v1/Chassis/1/NetworkAdapters/A/NetworkPorts": {"Members": []},
        })
        schema = _schema({"NetworkAdapter": adapters})
        result = await collect_v2_resources(schema, lane_resources=("NetworkAdapter",), fetch=transport,
                                            context={"chassis_uri": "/redfish/v1/Chassis/1/"})
        assert transport.requested == [
            "/redfish/v1/Chassis/1/NetworkAdapters",
            "/redfish/v1/Chassis/1/NetworkAdapters/A/",  # BMC member link: verbatim
            "/redfish/v1/Chassis/1/NetworkAdapters/A/NetworkPorts",
        ]
        assert result["NetworkAdapter"][0].children["Port"] == []

    @pytest.mark.anyio
    async def test_bootstrap_collection_templates_are_normalized_member_links_are_not(self):
        # 10. bootstrap collection URI templates use the same rendering; the
        # captured chassis member link itself stays authoritative/verbatim.
        common = load_schema_file(COMMON_YML)
        common = replace(common, bootstrap=replace(common.bootstrap, chassis_collection_uri="{{ chassis_collection }}/"))
        transport = Transport({
            "/redfish/v1/": {"Id": "RootService", "Systems": {"@odata.id": "/redfish/v1/Systems"},
                             "Chassis": {"@odata.id": "/redfish/v1/Chassis/"}},
            "/redfish/v1/Systems": {"Members": [{"@odata.id": "/redfish/v1/Systems/1/"}]},
            "/redfish/v1/Systems/1/": {"Id": "1", "Manufacturer": "HPE", "Model": "ProLiant DL380 Gen11"},
            "/redfish/v1/Chassis/": {"Members": [{"@odata.id": "/redfish/v1/Chassis/1/"}]},
        })
        captures, _ = await discover_bootstrap(common, transport)
        assert "/redfish/v1/Chassis/" in transport.requested
        assert "/redfish/v1/Chassis//" not in transport.requested
        assert captures["chassis_uri"] == "/redfish/v1/Chassis/1/"  # authoritative link kept
        assert captures["system_uri"] == "/redfish/v1/Systems/1/"

    @pytest.mark.anyio
    @pytest.mark.parametrize("strategy,context,raw,parent", [
        (StrategyDef(id="c", kind="object", uri_from_capture="link"), {"link": "/redfish/v1/Chassis/1//Odd"}, {}, None),
        (StrategyDef(id="r", kind="object", uri_from_resource="Src", uri_from_path='$.Link."@odata.id"'),
         {}, {"Src": {"Link": {"@odata.id": "/redfish/v1/Chassis/1//Odd"}}}, None),
        (StrategyDef(id="p", kind="object", uri_from_parent_path='$.Link."@odata.id"'),
         {}, {}, {"Link": {"@odata.id": "/redfish/v1/Chassis/1//Odd"}}),
    ])
    async def test_direct_redfish_links_are_not_rewritten(self, strategy, context, raw, parent):
        # 11. URIFrom.Capture/Resource/ParentPath are authoritative BMC links.
        transport = Transport({"/redfish/v1/Chassis/1//Odd": {"Id": "odd"}})
        records = await execute_resource(ResourceDef(name="R", strategies=(strategy,)), fetch=transport,
                                         context=context, resource_raw_by_name=raw, parent_body=parent)
        assert transport.requested == ["/redfish/v1/Chassis/1//Odd"]
        assert records[0].raw == {"Id": "odd"}

    @pytest.mark.anyio
    async def test_member_and_pagination_links_are_not_rewritten(self):
        transport = Transport({
            "/redfish/v1/Systems/1/Memory": {"Members": [{"@odata.id": "/redfish/v1/Systems/1/Memory//A"}],
                                             "Members@odata.nextLink": "/redfish/v1/Systems/1/Memory//?page=2"},
            "/redfish/v1/Systems/1/Memory//?page=2": {"Members": [{"@odata.id": "/redfish/v1/Systems/1/Memory//B"}]},
            "/redfish/v1/Systems/1/Memory//A": {"Id": "A"},
            "/redfish/v1/Systems/1/Memory//B": {"Id": "B"},
        })
        resource = ResourceDef(name="M", strategies=(StrategyDef(
            id="m", kind="collection", uri_template="{{ s }}/Memory", members='$.Members[*]."@odata.id"'),))
        records = await execute_resource(resource, fetch=transport, context={"s": "/redfish/v1/Systems/1/"},
                                         resource_raw_by_name={})
        assert [r.raw["Id"] for r in records] == ["A", "B"]
        assert transport.requested[1:] == ["/redfish/v1/Systems/1/Memory//?page=2", "/redfish/v1/Systems/1/Memory//A",
                                           "/redfish/v1/Systems/1/Memory//B"]

    @pytest.mark.anyio
    async def test_telemetry_service_link_is_not_rewritten(self):
        seen = []

        async def reducer(strategy, root, fetch):
            return [{"v": root["Id"]}]

        transport = Transport({"/redfish/v1/TelemetryService//": {"Id": "t"}})
        resource = ResourceDef(name="T", strategies=(StrategyDef(id="t", kind="telemetry-reports"),))
        records = await execute_resource(resource, fetch=transport, context={"telemetry_service": "/redfish/v1/TelemetryService//"},
                                         resource_raw_by_name={}, telemetry_reducer=reducer)
        assert transport.requested == ["/redfish/v1/TelemetryService//"] and records[0].raw == {"v": "t"}


# ---------------------------------------------------------------------------
# B. Strategy fallback on a resource-scoped HTTP failure
# ---------------------------------------------------------------------------


def _schema(resources: dict[str, ResourceDef]):
    from redfish_collector.core.schema.models import VendorModelSchemaV2
    return VendorModelSchemaV2(path="synthetic.yml", model="Synthetic", family=None, missing_value="N/A",
                               fast_resources=(), slow_resources=tuple(resources), resources=resources, components={})


def _two_strategy_resource(name="NetworkAdapter", *, required=False) -> ResourceDef:
    return ResourceDef(name=name, required=required, strategies=(
        StrategyDef(id="chassis", kind="object", uri_template="{{ chassis_uri }}/NetworkAdapters"),
        StrategyDef(id="system", kind="object", uri_template="/redfish/v1/Systems/1/NetworkAdapters"),
    ))


class TestStrategyFallback:
    @pytest.mark.anyio
    async def test_first_strategy_404_second_strategy_succeeds(self):
        transport = Transport({"/redfish/v1/Systems/1/NetworkAdapters": {"Id": "via-system"}})
        records = await execute_resource(_two_strategy_resource(), fetch=_scoped(transport),
                                         context={"chassis_uri": "/redfish/v1/Chassis/1"}, resource_raw_by_name={})
        assert transport.requested == ["/redfish/v1/Chassis/1/NetworkAdapters", "/redfish/v1/Systems/1/NetworkAdapters"]
        assert records[0].raw == {"Id": "via-system"}

    @pytest.mark.anyio
    async def test_exhausted_strategies_keep_structured_cause(self):
        transport = Transport({})
        with pytest.raises(ExecutorError) as raised:
            await execute_resource(_two_strategy_resource(), fetch=_scoped(transport),
                                   context={"chassis_uri": "/redfish/v1/Chassis/1"}, resource_raw_by_name={})
        statuses = [getattr(e, "status", None) for e in _chain(raised.value)]
        assert 404 in statuses
        assert any(isinstance(e, ClientResponseError) for e in _chain(raised.value))


def _chain(exc: BaseException) -> list[BaseException]:
    seen, out = set(), []
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        out.append(exc)
        exc = exc.__cause__
    return out


# ---------------------------------------------------------------------------
# C/D. Optional vs required resource on a resource-scoped HTTP failure
# ---------------------------------------------------------------------------


class TestOptionalAndRequiredResources:
    def _resources(self, *, required: bool) -> dict[str, ResourceDef]:
        obj = lambda name, uri: ResourceDef(name=name, strategies=(StrategyDef(id="main", kind="object", uri_template=uri),))
        return {
            "Storage": obj("Storage", "/redfish/v1/Systems/1/Storage"),
            "NetworkAdapter": _two_strategy_resource(required=required),
            "Processor": obj("Processor", "/redfish/v1/Systems/1/Processors"),
        }

    def _transport(self) -> Transport:
        return Transport({"/redfish/v1/Systems/1/Storage": {"Id": "s"}, "/redfish/v1/Systems/1/Processors": {"Id": "p"}})

    @pytest.mark.anyio
    async def test_optional_404_is_omitted_and_logged_once_with_status(self, caplog):
        caplog.set_level(logging.WARNING)
        transport = self._transport()
        schema = _schema(self._resources(required=False))
        result = await collect_v2_resources(
            schema, lane_resources=schema.slow_resources, fetch=_scoped(transport),
            context={"chassis_uri": "/redfish/v1/Chassis/1/"},
            diagnostic_fields={"target": HOST, "profile": "profile2", "cycle_id": "c1", "lane": "slow"},
        )
        assert result["NetworkAdapter"] == []
        assert [r.raw["Id"] for r in result["Storage"] + result["Processor"]] == ["s", "p"]
        omitted = [r for r in caplog.records if getattr(r, "event", None) == "optional_resource_omitted"]
        assert len(omitted) == 1
        record = omitted[0]
        assert (record.target, record.profile, record.cycle_id, record.lane) == (HOST, "profile2", "c1", "slow")
        assert (record.resource, record.strategy, record.http_status) == ("NetworkAdapter", "system", 404)
        assert record.root_error_type == "ClientResponseError"
        RedactingFilter().filter(record)
        RedactingFilter().filter(record)
        payload = json.loads(record.getMessage().split(": ", 1)[1])
        assert payload["http_status"] == 404 and payload["event"] == "optional_resource_omitted"

    @pytest.mark.anyio
    async def test_required_404_fails_the_lane_with_identifiable_cause(self):
        from redfish_collector.core.schema.pipeline import collect_v2_target
        transport = self._transport()
        schema = _schema(self._resources(required=True))
        common = load_schema_file(COMMON_YML)
        with pytest.raises(TargetSelectionError) as raised:
            await collect_v2_target(common, fetch=_scoped(transport), lane="slow",
                                    bootstrap_ctx={"chassis_uri": "/redfish/v1/Chassis/1/"}, selected_schema=schema)
        chain = _chain(raised.value)
        assert any(isinstance(e, ClientResponseError) and e.status == 404 for e in chain)
        assert "Processors" not in " ".join(transport.requested)  # lane stopped at the required failure


# ---------------------------------------------------------------------------
# F/G. Errors that must never be translated into a resource omission
# ---------------------------------------------------------------------------


class TestNonResourceScopedErrorsPropagate:
    @pytest.mark.anyio
    @pytest.mark.parametrize("error", [
        _http_error(401, "/redfish/v1/Chassis/1/NetworkAdapters"),          # session rejected
        _http_error(403, "/redfish/v1/Chassis/1/NetworkAdapters"),          # session on some firmware
        _exhausted_error(429, "/redfish/v1/Chassis/1/NetworkAdapters"),     # throttled: BMC-wide
        _exhausted_error(503, "/redfish/v1/Chassis/1/NetworkAdapters"),     # server error after retries
        DeadlineExceededError("no remaining deadline before attempt 2"),     # lane/cycle deadline
        SameTargetViolation("host mismatch"),                                # containment: fail closed
        ResponseTooLargeError("Content-Length too large"),                   # FR-038 permanent
        ClientConnectorError(None, OSError("connection refused")),
        RuntimeError("programming error"),
    ], ids=["401", "403", "429-exhausted", "503-exhausted", "deadline", "same-target", "too-large", "connector", "bug"])
    async def test_error_propagates_unchanged_and_is_not_omitted(self, error):
        transport = Transport({"/redfish/v1/Chassis/1/NetworkAdapters": error})
        schema = _schema({"NetworkAdapter": _two_strategy_resource()})
        with pytest.raises(type(error)) as raised:
            await collect_v2_resources(schema, lane_resources=("NetworkAdapter",), fetch=_scoped(transport),
                                       context={"chassis_uri": "/redfish/v1/Chassis/1"})
        assert raised.value is error
        assert not isinstance(raised.value, ExecutorError)
        assert transport.requested == ["/redfish/v1/Chassis/1/NetworkAdapters"]  # no fallback attempted

    @pytest.mark.anyio
    async def test_external_cancellation_propagates(self):
        started = asyncio.Event()

        async def hanging(url):
            started.set()
            await asyncio.sleep(3600)

        schema = _schema({"NetworkAdapter": _two_strategy_resource()})
        task = asyncio.create_task(collect_v2_resources(schema, lane_resources=("NetworkAdapter",), fetch=_scoped(hanging),
                                                        context={"chassis_uri": "/redfish/v1/Chassis/1"}))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.parametrize("status", [400, 404, 405, 410])
    def test_resource_scoped_statuses(self, status):
        from redfish_collector.core.targets import request_execution
        classify = getattr(request_execution, "resource_scoped_http_status", None)
        if classify is None:
            pytest.fail("request_execution.resource_scoped_http_status is not implemented")
        assert classify(_http_error(status, "/x")) == status
        assert classify(_http_error(401, "/x")) is None
        assert classify(_http_error(403, "/x")) is None  # some firmware: expired session
        assert classify(_exhausted_error(429, "/x")) is None
        assert classify(_exhausted_error(500, "/x")) is None
        assert classify(DeadlineExceededError("x")) is None


# ---------------------------------------------------------------------------
# Logging: the production `';,` artifact
# ---------------------------------------------------------------------------


def test_production_404_message_stays_valid_json_after_both_handler_filters():
    """The production line was observed as `...NetworkAdapters'";, "error_type"`.
    The exporter's own path (summary -> json.dumps -> RedactingFilter on BOTH
    root handlers) is shown here to emit valid JSON with no `;` — the
    artifact is not produced by redaction (see the report)."""
    from redfish_collector.core.lanes.slow import SlowLaneError
    err = _http_error(404, "/redfish/v1/Chassis/1//NetworkAdapters")
    try:
        raise SlowLaneError(safe_exception_summary(err)) from err
    except SlowLaneError as exc:
        message = safe_exception_summary(exc)
    line = json.dumps({"error_message": message, "error_type": "SlowLaneError"}, sort_keys=True)
    record = logging.LogRecord("x", logging.WARNING, __file__, 1, "Slow-lane collection failed: %s", (line,), None)
    shared = RedactingFilter()
    shared.filter(record)
    shared.filter(record)
    rendered = record.getMessage()
    assert ";" not in rendered
    assert json.loads(rendered.split(": ", 1)[1])["error_message"].endswith("NetworkAdapters'")


# ---------------------------------------------------------------------------
# E. Child resources: Required honoured, HTTP omissions reported once
# ---------------------------------------------------------------------------


def _adapters_with_ports(*, child_required: bool, parent_required: bool = False) -> ResourceDef:
    ports = ResourceDef(name="Port", required=child_required, strategies=(StrategyDef(
        id="ports", kind="collection", uri_from_parent_path='$.Ports."@odata.id"', members='$.Members[*]."@odata.id"'),))
    return ResourceDef(name="NetworkAdapter", required=parent_required, strategies=(StrategyDef(
        id="main", kind="collection", uri_template="/redfish/v1/Chassis/1/NetworkAdapters",
        members='$.Members[*]."@odata.id"', children={"Port": ports}),))


def _adapter_transport() -> Transport:
    return Transport({
        "/redfish/v1/Chassis/1/NetworkAdapters": {"Members": [{"@odata.id": "/a/1"}, {"@odata.id": "/a/2"}]},
        "/a/1": {"Id": "1", "Ports": {"@odata.id": "/a/1/Ports"}},
        "/a/2": {"Id": "2", "Ports": {"@odata.id": "/a/2/Ports"}},
        "/redfish/v1/Systems/1/Processors": {"Id": "p"},
    })


class TestChildResources:
    def _schema(self, adapters: ResourceDef):
        return _schema({"NetworkAdapter": adapters, "Processor": ResourceDef(name="Processor", strategies=(
            StrategyDef(id="main", kind="object", uri_template="/redfish/v1/Systems/1/Processors"),))})

    @pytest.mark.anyio
    async def test_optional_child_404_keeps_parents_and_is_logged_once(self, caplog):
        caplog.set_level(logging.WARNING)
        schema = self._schema(_adapters_with_ports(child_required=False))
        result = await collect_v2_resources(schema, lane_resources=schema.slow_resources, fetch=_scoped(_adapter_transport()),
                                            context={}, diagnostic_fields={"lane": "slow"})
        assert [r.raw["Id"] for r in result["NetworkAdapter"]] == ["1", "2"]
        assert all(r.children["Port"] == [] for r in result["NetworkAdapter"])
        assert result["Processor"][0].raw == {"Id": "p"}
        omitted = [r for r in caplog.records if getattr(r, "event", None) == "optional_resource_omitted"]
        assert [(r.resource, r.http_status) for r in omitted] == [("NetworkAdapter.Port", 404)]

    @pytest.mark.anyio
    async def test_required_child_fails_its_optional_parent_only(self):
        schema = self._schema(_adapters_with_ports(child_required=True))
        result = await collect_v2_resources(schema, lane_resources=schema.slow_resources,
                                            fetch=_scoped(_adapter_transport()), context={})
        assert result["NetworkAdapter"] == []
        assert result["Processor"][0].raw == {"Id": "p"}

    @pytest.mark.anyio
    async def test_required_child_under_required_parent_fails_the_lane(self):
        schema = self._schema(_adapters_with_ports(child_required=True, parent_required=True))
        with pytest.raises(ExecutorError) as raised:
            await collect_v2_resources(schema, lane_resources=schema.slow_resources,
                                       fetch=_scoped(_adapter_transport()), context={})
        assert any(isinstance(e, ClientResponseError) and e.status == 404 for e in _chain(raised.value))

    @pytest.mark.anyio
    async def test_missing_child_link_is_not_reported(self, caplog):
        caplog.set_level(logging.WARNING)
        transport = _adapter_transport()
        transport.routes["/a/1"] = {"Id": "1"}
        transport.routes["/a/2"] = {"Id": "2"}
        schema = self._schema(_adapters_with_ports(child_required=False))
        await collect_v2_resources(schema, lane_resources=schema.slow_resources, fetch=_scoped(transport), context={})
        assert not [r for r in caplog.records if getattr(r, "event", None) == "optional_resource_omitted"]


@pytest.mark.anyio
async def test_one_404_member_link_omits_that_optional_resource(caplog):
    """Pinned behaviour change (contract: "Optional resource failure omits
    that resource"): one stale member link now omits the optional resource
    in a published Slow generation instead of failing the whole lane."""
    caplog.set_level(logging.WARNING)
    transport = Transport({
        "/redfish/v1/Systems/1/Memory": {"Members": [{"@odata.id": "/m/1"}, {"@odata.id": "/m/stale"}]},
        "/m/1": {"Id": "1"},
        "/redfish/v1/Systems/1/Processors": {"Id": "p"},
    })
    schema = _schema({
        "MemoryDIMM": ResourceDef(name="MemoryDIMM", strategies=(StrategyDef(
            id="main", kind="collection", uri_template="/redfish/v1/Systems/1/Memory", members='$.Members[*]."@odata.id"'),)),
        "Processor": ResourceDef(name="Processor", strategies=(StrategyDef(
            id="main", kind="object", uri_template="/redfish/v1/Systems/1/Processors"),)),
    })
    result = await collect_v2_resources(schema, lane_resources=schema.slow_resources, fetch=_scoped(transport), context={})
    assert result["MemoryDIMM"] == [] and result["Processor"][0].raw == {"Id": "p"}
    omitted = [r for r in caplog.records if getattr(r, "event", None) == "optional_resource_omitted"]
    assert [(r.resource, r.http_status) for r in omitted] == [("MemoryDIMM", 404)]
