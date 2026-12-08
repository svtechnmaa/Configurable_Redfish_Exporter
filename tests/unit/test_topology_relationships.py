"""Current-snapshot topology joins through shipped schemas and metric config."""
from collections import Counter
from copy import deepcopy

import pytest
import yaml
from prometheus_client import CollectorRegistry

from redfish_collector.core.schema.executor import extract_component
from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.pipeline import (
    collect_v2_resources, extract_v2_components, _resolve_network_adapter_relationships,
)
from redfish_collector.routers.prometheus import _emit_metrics
from test_storage_relationships import MODELS, SCHEMAS, storage_fixture, collect_storage

CONFIG = SCHEMAS.parent / 'configs/sample.yml'
PORT_NAMES = ['PhysicalServer_NetworkPort' + suffix
              for suffix in ('Status', 'Health', 'LinkStatus', 'SpeedMbps')]


def emit(data, names, host='192.0.2.1'):
    metrics = [m for m in yaml.safe_load(CONFIG.read_text())['Metrics'] if m['Name'] in names]
    registry = CollectorRegistry()
    _emit_metrics(registry, {}, {'Common': [{'Id': '1', 'HostName': 'fixture'}], **data}, host, metrics)
    return [s for f in registry.collect() for s in f.samples]


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
@pytest.mark.parametrize('link', ['Ports', 'NetworkPorts'])
async def test_network_parent_identity_all_models(model, link):
    schema = load_schema_file(SCHEMAS / model)
    assert 'NetworkAdapter' in schema.slow_resources
    assert 'NetworkAdapter' not in schema.fast_resources
    inline = model in ('HPEProLiantGen9.yml', 'HPEProLiantGen10.yml')
    template = schema.resources['NetworkAdapter'].strategies[0].uri_template
    base = template.replace('{{ system_id }}', '1').replace('{{ chassis_uri }}', '/redfish/v1/Chassis/1')
    routes = {base: {'Members': []}}
    for adapter_id in ('a', 'b'):
        uri = base + '/' + adapter_id
        ports = [{'Id': str(i), 'MacAddress': '02:00:00:00:00:01',
                  'AssociatedNetworkAddresses': ['02:00:00:00:00:01'],
                  'CurrentLinkSpeedMbps': 1000,
                  'Status': {'State': 'Enabled', 'Health': 'Warning'},
                  'LinkStatus': 'LinkUp', 'SpeedMbps': 1000} for i in (1, 2)]
        adapter = {'Id': adapter_id, '@odata.id': uri}
        routes[uri] = adapter
        routes[base]['Members'].append({'@odata.id': uri})
        if inline:
            adapter['PhysicalPorts'] = ports
        else:
            collection = uri + '/' + link
            adapter[link] = {'@odata.id': collection}
            routes[collection] = {'Members': []}
            for port in ports:
                port_uri = collection + '/' + port['Id']
                port['@odata.id'] = port_uri
                routes[port_uri] = port
                routes[collection]['Members'].append({'@odata.id': port_uri})
    original = deepcopy(routes)
    calls = Counter()

    async def fetch(uri):
        calls[uri] += 1
        assert uri in routes, f'unexpected request {uri}'
        return deepcopy(routes[uri])

    resources = await collect_v2_resources(schema, lane_resources=('NetworkAdapter',), fetch=fetch,
                                          context={'system_id': '1', 'chassis_uri': '/redfish/v1/Chassis/1'})
    data = extract_v2_components(schema, resources)
    baseline = extract_component(schema.components['NetworkAdapter'], resources=resources,
                                 missing_value=schema.missing_value)
    without_parent = deepcopy(data['NetworkAdapter'])
    for adapter in without_parent:
        for port in adapter['PhysicalPort']:
            del port['AdapterURI']
    assert without_parent == baseline  # every existing normalized field stays exact
    assert routes == original
    assert set(calls) == set(routes)
    assert all(count == 1 for count in calls.values())
    for adapter in data['NetworkAdapter']:
        assert len(adapter['PhysicalPort']) == 2
        for port in adapter['PhysicalPort']:
            assert port['AdapterURI'] == adapter['URI']
            assert port['URI'] == ('Unknown' if inline else adapter['URI'] + '/' + link + '/' + port['Id'])
            assert port['MACAddress'] == '02:00:00:00:00:01'
    for host in ('192.0.2.1', '192.0.2.2'):
        samples = emit(data, PORT_NAMES, host)
        assert len(samples) == 16  # overlapping port IDs/MACs never overwrite another adapter
        for name, expected in zip(PORT_NAMES, (0, 1, 0, 1000)):
            selected = [s for s in samples if s.name == name]
            assert len(selected) == 4
            assert {s.labels['AdapterURI'] for s in selected} == {base + '/a', base + '/b'}
            assert all(s.value == expected and s.labels['ServerAddress'] == host for s in selected)
    assert extract_v2_components(schema, resources) == data  # deterministic, raw input unmodified


@pytest.mark.parametrize('uri', [None, '', 'Unknown', 'unavailable', 7])
def test_missing_collections_and_parent_uri(uri):
    _resolve_network_adapter_relationships([], 'unavailable')
    adapters = [{'Id': 'empty'}, {'Id': 'empty-list', 'PhysicalPort': []},
                {'Id': 'parent', 'URI': uri, 'PhysicalPort': [{'Id': '1', 'URI': 'Unknown'}]}]
    _resolve_network_adapter_relationships(adapters, 'unavailable')
    expected = uri if isinstance(uri, str) and uri else 'unavailable'
    assert adapters[-1]['PhysicalPort'] == [{'Id': '1', 'URI': 'Unknown', 'AdapterURI': expected}]
    before = deepcopy(adapters)
    _resolve_network_adapter_relationships(adapters, 'unavailable')
    assert adapters == before


def test_fresh_snapshot_and_target_relationship_isolation():
    first = [{'Id': 'a', 'URI': '/adapters/a', 'PhysicalPort': [{'Id': '1', 'URI': 'Unknown'}]}]
    second = deepcopy(first)
    second[0]['URI'] = '/adapters/b'
    _resolve_network_adapter_relationships(first, 'Unknown')
    second[0]['PhysicalPort'][0]['AdapterURI'] = '/stale'
    _resolve_network_adapter_relationships(second, 'Unknown')
    assert first[0]['PhysicalPort'][0]['AdapterURI'] == '/adapters/a'
    assert second[0]['PhysicalPort'][0]['AdapterURI'] == '/adapters/b'


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
async def test_storage_join_identity_all_models(model):
    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, uris = storage_fixture(model, False)
    for uri in uris:
        routes[uri].update(Model='identical', MediaType='SSD', UncorrectedReadErrors=7, UncorrectedWriteErrors=9)
    storage, _ = await collect_storage(schema, routes)
    names = ['PhysicalServer_PhysicalDrive' + s for s in
             ('Health', 'Status', 'CapacityBytes', 'UncorrectedReadErrors', 'UncorrectedWriteErrors')]
    names.append('PhysicalServer_LogicalVolumeDriveMembership')
    samples = emit({'Storage': storage}, names)
    for suffix, value in [('Health', 0), ('Status', 0), ('CapacityBytes', 1000),
                          ('UncorrectedReadErrors', 7), ('UncorrectedWriteErrors', 9)]:
        selected = [s for s in samples if s.name == 'PhysicalServer_PhysicalDrive' + suffix]
        assert len(selected) == 4
        assert {s.labels['URI'] for s in selected} == set(uris)
        assert all(s.value == value for s in selected)
        if suffix in ('Health', 'Status'):
            assert {s.labels['SerialNumber'] for s in selected} == {'a-1', 'a-2', 'b-1', 'b-2'}
            assert all(s.labels['Model'] == 'identical' and s.labels['MediaType'] == 'SSD' for s in selected)
    membership = [s for s in samples if s.name.endswith('DriveMembership')]
    assert len(membership) == 2
    assert all(s.labels['DriveURI'] == uris[0] and s.value == 1 for s in membership)
    assert storage[1]['LogicalVolume'] == []  # standalone drives still present
    for uri in uris:
        del routes[uri]['@odata.id']
    missing, _ = await collect_storage(schema, routes)
    assert all(d['URI'] == schema.missing_value for c in missing for d in c['PhysicalDrive'])
    missing_samples = emit({'Storage': missing}, names)
    assert not any(s.name.endswith('DriveMembership') for s in missing_samples)
    assert all(s.labels['URI'] == schema.missing_value for s in missing_samples)
