"""Schema-driven attribution, including reuse and per-page inline provenance."""
import asyncio
import copy
import json
from types import SimpleNamespace
from pathlib import Path

import pytest
from jsonpath_ng.ext import parse

from redfish_collector.core.debug.artifacts import DebugArtifactStore
from redfish_collector.core.debug.raw_capture import RawAttempt, RawCapture, active_capture
from redfish_collector.core.schema.executor import execute_children, execute_resource
from redfish_collector.core.schema.models import ResourceDef, StrategyDef
from redfish_collector.core.schema.pipeline import _reuse_once_fetch


@pytest.fixture
def capture(tmp_path):
    store = DebugArtifactStore(str(tmp_path), write_raw_data=True)
    capture = RawCapture(store, ("192.0.2.1", "sample"), "cycle", "slow")
    context = SimpleNamespace(is_live=lambda: True, token="test-secret")
    target = SimpleNamespace(active_cycle=context)
    observer = RawAttempt(capture, context, target, {"id": 1, "lane": "slow"})
    token = active_capture.set(observer)
    calls = []
    def transport(bodies):
        async def fetch(uri):
            calls.append(uri)
            await asyncio.sleep(0)
            body = copy.deepcopy(bodies[uri])
            observer.observe(uri, body, context.token, "192.0.2.1", "cycle")
            return body
        return fetch
    yield capture, calls, transport
    active_capture.reset(token)


async def execute(resource, fetch):
    records = await execute_resource(resource, fetch=fetch, context={}, resource_raw_by_name={})
    await execute_children(resource, records, fetch=fetch, context={}, resource_raw_by_name={},
                           telemetry_reducer=None, max_depth=4)
    return records


def filtered(capture, name):
    capture.write()
    artifact = next(Path(capture.store.root_directory).glob('*/RawSlowData.json'))
    data = json.loads(artifact.read_text())
    return [m.value for m in parse(f"$.responses[?(@.resource == '{name}')]").find(data)]


@pytest.mark.anyio
async def test_bootstrap_reuse_preserves_original_metadata(capture):
    cap, calls, transport = capture
    fetch = transport({"/system": {"Id": "1", "Oem": {"Reading": 12}}})
    body = await fetch("/system")
    resource = ResourceDef("CustomSystem", strategies=(StrategyDef("one", "object", uri_template="/system"),))
    await execute(resource, _reuse_once_fetch(fetch, "/system", body))
    assert calls == ["/system"]
    assert cap.responses[0]["resource"] is None
    assert len(cap.responses) == 2
    assert {k: v for k, v in cap.responses[1].items() if k != "resource"} == {
        k: v for k, v in cap.responses[0].items() if k != "resource"
    }
    assert filtered(cap, "CustomSystem")[0]["body"] == body


@pytest.mark.anyio
async def test_fallback_collection_pages_members_and_nested_resource_paths(capture):
    cap, calls, transport = capture
    leaf = ResourceDef("Leaf", strategies=(StrategyDef("leaf", "object", uri_from_parent_path="$.Child"),))
    child = ResourceDef("Nested", strategies=(StrategyDef("inline", "inline-collection", members="$.Inline[*]", children={"Leaf": leaf}),))
    resource = ResourceDef("CustomInventory", strategies=(
        StrategyDef("fallback", "object", uri_template="/skip", when_path="$.Supported", when_equals=True),
        StrategyDef("collection", "collection", uri_template="/page1", members="$.Members[*]", children={"Nested": child}),
    ))
    bodies = {
        "/skip": {"Supported": False},
        "/page1": {"Members": [{"@odata.id": "/member1"}], "Members@odata.nextLink": "/page2"},
        "/page2": {"Members": [{"@odata.id": "/member2"}]},
        "/member1": {"Id": "1", "Inline": [{"Child": "/leaf1"}]},
        "/member2": {"Id": "2", "Inline": [{"Child": "/leaf2"}]},
        "/leaf1": {"Id": "L1"}, "/leaf2": {"Id": "L2"},
    }
    await execute(resource, transport(bodies))
    assert set(calls) == set(bodies) and len(calls) == len(bodies)
    assert {r["uri"] for r in filtered(cap, "CustomInventory")} == {"/skip", "/page1", "/page2", "/member1", "/member2"}
    assert {r["uri"] for r in filtered(cap, "CustomInventory.Nested")} == {"/member1", "/member2"}
    assert {r["uri"] for r in filtered(cap, "CustomInventory.Nested.Leaf")} == {"/leaf1", "/leaf2"}
    assert all(r["body"] == bodies[r["uri"]] for r in cap.responses)


@pytest.mark.anyio
async def test_inline_members_keep_their_own_page_and_multiple_child_contexts(capture):
    cap, calls, transport = capture
    children = {name: ResourceDef(name, strategies=(StrategyDef("s", "inline-collection", members="$.Readings[*]"),))
                for name in ("First", "Second")}
    resource = ResourceDef("Paged", strategies=(StrategyDef("s", "collection", uri_template="/p1", members="$.Members[*]", children=children),))
    bodies = {
        "/p1": {"Members": [{"Id": "one", "Readings": [{"Value": 1}]}], "Members@odata.nextLink": "/p2"},
        "/p2": {"Members": [{"Id": "two", "Readings": [{"Value": 2}]}]},
    }
    await execute(resource, transport(bodies))
    assert calls == ["/p1", "/p2"]
    for name in children:
        records = filtered(cap, f"Paged.{name}")
        assert [r["uri"] for r in records] == ["/p1", "/p2"]
        assert [r["body"] for r in records] == [bodies["/p1"], bodies["/p2"]]


@pytest.mark.anyio
async def test_concurrent_resource_scopes_do_not_leak(capture):
    cap, calls, transport = capture
    bodies = {"/a": {"Id": "a"}, "/b": {"Id": "b"}, "/discovery": {"Id": "d"}}
    fetch = transport(bodies)
    await asyncio.gather(*(execute(ResourceDef(name, strategies=(StrategyDef("s", "object", uri_template=uri),)), fetch)
                           for name, uri in (("Alpha", "/a"), ("Beta", "/b"))))
    await fetch("/discovery")
    assert {(r["resource"], r["uri"]) for r in cap.responses} == {("Alpha", "/a"), ("Beta", "/b"), (None, "/discovery")}
