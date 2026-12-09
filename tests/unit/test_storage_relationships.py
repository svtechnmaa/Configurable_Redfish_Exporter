"""Storage relationships are URI references, not a second drive inventory.

Exercise every shipped model through real collection and reconstruction, with
strict request accounting (including shared drives and unresolved references).
"""
from collections import Counter
from copy import deepcopy
from pathlib import Path

import pytest

from redfish_collector.core.schema.executor import ExecutorError
from redfish_collector.core.schema.loader import load_schema_file
from redfish_collector.core.schema.pipeline import collect_v2_resources, extract_v2_components

SCHEMAS = Path(__file__).resolve().parents[2] / 'src/redfish_collector/core/templates/schemas'
MODELS = sorted(path.name for path in SCHEMAS.glob('*.yml') if path.name != 'Common.yml')


def storage_fixture(model, inline):
    smart = model in ('HPEProLiantGen9.yml', 'HPEProLiantGen10.yml')
    base = '/redfish/v1/Systems/1/' + ('SmartStorage/ArrayControllers' if smart else 'Storage')
    routes = {base: {'Members': []}}
    volumes = []
    drive_uris = []
    for controller_id in ('a', 'b'):
        controller_uri = f'{base}/{controller_id}'
        volume_collection = controller_uri + ('/LogicalDrives' if smart else '/Volumes')
        drive_collection = controller_uri + '/DiskDrives'
        controller = {'Id': controller_id, '@odata.id': controller_uri,
                      'Volumes': {'@odata.id': volume_collection}}
        routes[base]['Members'].append({'@odata.id': controller_uri})
        routes[controller_uri] = controller
        routes[volume_collection] = {'Members': []}
        drives = []
        for drive_id in ('1', '2'):
            uri = drive_collection + '/' + drive_id
            drive_uris.append(uri)
            drive = {'Id': drive_id, '@odata.id': uri, 'CapacityBytes': 1000,
                     'SerialNumber': f'{controller_id}-{drive_id}',
                     'Status': {'State': 'Enabled', 'Health': 'OK'}}
            routes[uri] = drive
            drives.append(deepcopy(drive) if inline and not smart else {'@odata.id': uri})
        if smart:
            routes[drive_collection] = {'Members': drives}
        else:
            controller['Drives'] = drives
        # Controller b has only standalone drives; identical Ids must not cross-join.
        if controller_id == 'b':
            continue
        for volume_id in ('1', '2'):
            uri = volume_collection + '/' + volume_id
            refs = [{'@odata.id': drive_collection + '/1'}]
            volume = {'Id': volume_id, '@odata.id': uri, 'CapacityBytes': 1000,
                      'RAIDType': 'RAID1', 'Raid': 'RAID1',
                      'Links': {'DataDrives' if smart else 'Drives': refs}}
            routes[uri] = volume
            routes[volume_collection]['Members'].append({'@odata.id': uri})
            volumes.append(volume)
    return routes, volumes, drive_uris


async def collect_storage(schema, routes):
    calls = Counter()

    async def fetch(uri):
        calls[uri] += 1
        assert uri in routes, f'Unexpected request: {uri}'
        if routes[uri] is None:
            raise ExecutorError('unsupported resource')
        return deepcopy(routes[uri])

    assert 'Storage' in schema.slow_resources
    assert 'Storage' not in schema.fast_resources
    resources = await collect_v2_resources(
        schema, lane_resources=('Storage',), fetch=fetch, context={'system_id': '1'},
    )
    return extract_v2_components(schema, resources)['Storage'], calls


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
@pytest.mark.parametrize('inline', [False, True])
async def test_membership_is_scoped_uri_reference_and_collected_once(model, inline):
    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, drive_uris = storage_fixture(model, inline)
    storage, calls = await collect_storage(schema, routes)
    a, b = storage
    assert [c['Id'] for c in storage] == ['a', 'b']
    assert b['LogicalVolume'] == []
    assert len(b['PhysicalDrive']) == 2
    assert len(a['PhysicalDrive']) == 2
    for volume in a['LogicalVolume']:
        assert 'PhysicalDrive' not in volume  # no duplicate nested inventory
        members = [drive for drive in a['PhysicalDrive']
                   if {'@odata.id': drive['URI']} in volume['DriveReferences']]
        assert [drive['SerialNumber'] for drive in members] == ['a-1']
    assert all(count == 1 for count in calls.values())
    expected_fetches = 0 if inline and 'SmartStorage' not in drive_uris[0] else 1
    assert all(calls[uri] == expected_fetches for uri in drive_uris)

    # Next Slow collection reflects changed membership without a relationship cache.
    key = next(iter(volumes[0]['Links']))
    volumes[0]['Links'][key] = [{'@odata.id': drive_uris[1]}]
    refreshed, refreshed_calls = await collect_storage(schema, routes)
    assert refreshed[0]['LogicalVolume'][0]['DriveReferences'] == [{'@odata.id': drive_uris[1]}]
    assert a['LogicalVolume'][0]['DriveReferences'] == [{'@odata.id': drive_uris[0]}]
    assert refreshed_calls == calls


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
@pytest.mark.parametrize('references', [None, [], 'unsupported', [{'@odata.id': '/unresolved/drive'}]])
async def test_missing_or_unknown_membership_preserves_inventory(model, references):
    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, _ = storage_fixture(model, False)
    key = next(iter(volumes[0]['Links']))
    volumes[0]['Links'] = {} if references is None else {key: references}
    storage, calls = await collect_storage(schema, routes)
    expected = schema.missing_value if references is None or isinstance(references, str) else references
    assert storage[0]['LogicalVolume'][0]['DriveReferences'] == expected
    assert len(storage[0]['PhysicalDrive']) == 2
    assert '/unresolved/drive' not in calls


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
async def test_unsupported_volume_collection_does_not_hide_standalone_drives(model):
    schema = load_schema_file(SCHEMAS / model)
    routes, _, _ = storage_fixture(model, False)
    for uri in list(routes):
        if uri.endswith(('/LogicalDrives', '/Volumes')):
            routes[uri] = None
    storage, _ = await collect_storage(schema, routes)
    assert all(controller['LogicalVolume'] == [] for controller in storage)
    assert all(len(controller['PhysicalDrive']) == 2 for controller in storage)


@pytest.mark.anyio
@pytest.mark.parametrize('model', [name for name in MODELS if not name.startswith('FujitsuPRIMERGY')])
async def test_alternate_reference_selector_and_missing_drive_uri(model):
    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, drive_uris = storage_fixture(model, False)
    primary = next(iter(volumes[0]['Links']))
    alternate = 'Drives' if primary == 'DataDrives' else 'DataDrives'
    references = volumes[0]['Links'].pop(primary)
    volumes[0]['Links'][alternate] = references
    del routes[drive_uris[0]]['@odata.id']
    storage, _ = await collect_storage(schema, routes)
    assert storage[0]['LogicalVolume'][0]['DriveReferences'] == references
    drive = storage[0]['PhysicalDrive'][0]
    assert drive['URI'] == schema.missing_value
    assert drive['Id'] == '1'
    assert drive['SerialNumber'] == 'a-1'


@pytest.mark.anyio
@pytest.mark.parametrize('model', ['HPEProLiantGen9.yml', 'HPEProLiantGen10.yml'])
@pytest.mark.parametrize('collection_body', ['valid', 'missing', 'unsupported', 'empty'])
async def test_collection_references_do_not_recollect_drives(model, collection_body):
    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, drive_uris = storage_fixture(model, False)
    uri = volumes[0]['@odata.id'] + '/DataDrives'
    volumes[0]['Links']['DataDrives'] = {'@odata.id': uri}
    routes[uri] = {
        'valid': {'Members': [{'@odata.id': drive_uris[0]},
                              {'@odata.id': drive_uris[0]},
                              {'@odata.id': drive_uris[2]},
                              {'@odata.id': '/missing'}]},
        'missing': {},
        'unsupported': None,
        'empty': {'Members': []},
    }[collection_body]
    storage, calls = await collect_storage(schema, routes)
    members = storage[0]['LogicalVolume'][0]['MemberDrive']
    assert [m['DriveURI'] for m in members] == ([drive_uris[0]] if collection_body == 'valid' else [])
    assert all(n == 1 for n in calls.values())
    assert '/missing' not in calls
    if collection_body == 'valid':
        from redfish_collector.core.targets.target_state import (
            FastLaneState, SlowLaneState, merge_canonical_snapshot,
        )
        fast = FastLaneState().published({'Common': [{'Id': '1'}]}, now=1000)
        slow = SlowLaneState().published({'Storage': storage}, now=1000)
        routes[uri]['Members'] = [{'@odata.id': drive_uris[1]}]
        refreshed, refreshed_calls = await collect_storage(schema, routes)
        assert refreshed[0]['LogicalVolume'][0]['MemberDrive'][0]['DriveURI'] == drive_uris[1]
        assert members[0]['DriveURI'] == drive_uris[0]
        assert calls == refreshed_calls
        old_snapshot = merge_canonical_snapshot(fast, slow, now=1001)
        slow = slow.published({'Storage': refreshed}, now=1001)
        new_snapshot = merge_canonical_snapshot(fast, slow, now=1002)
        assert old_snapshot['Storage'][0]['LogicalVolume'][0]['MemberDrive'][0]['DriveURI'] == drive_uris[0]
        assert new_snapshot['Storage'][0]['LogicalVolume'][0]['MemberDrive'][0]['DriveURI'] == drive_uris[1]
        assert slow.generation == 2


@pytest.mark.anyio
@pytest.mark.parametrize('model', MODELS)
async def test_sample_storage_metrics_and_existing_output(model):
    import yaml
    from prometheus_client import CollectorRegistry, generate_latest
    from redfish_collector.routers.prometheus import _emit_metrics

    schema = load_schema_file(SCHEMAS / model)
    routes, volumes, drive_uris = storage_fixture(model, False)
    for uri in drive_uris:
        routes[uri].update(UncorrectedReadErrors=7, UncorrectedWriteErrors=9)
    storage, _ = await collect_storage(schema, routes)
    config = yaml.safe_load((SCHEMAS.parent / 'configs/sample.yml').read_text())
    metrics = config['Metrics']
    data = {'Common': [{'Id': '1', 'HostName': 'fixture'}], 'Storage': storage}

    def emit(data, metrics):
        registry = CollectorRegistry()
        _emit_metrics(registry, {}, data, '192.0.2.1', metrics)
        return registry, generate_latest(registry)

    new_names = {'PhysicalServer_LogicalVolumeDriveMembership',
                 'PhysicalServer_PhysicalDriveCapacityBytes',
                 'PhysicalServer_PhysicalDriveUncorrectedReadErrors',
                 'PhysicalServer_PhysicalDriveUncorrectedWriteErrors'}
    selected = [m for m in metrics if m['Name'] in new_names]
    registry, _ = emit(data, selected)
    samples = [s for f in registry.collect() for s in f.samples]
    membership = [s for s in samples if s.name.endswith('Membership')]
    assert len(membership) == 2
    assert all(s.value == 1 and set(s.labels) == {'ServerAddress', 'VolumeURI', 'DriveURI'}
               and s.labels['DriveURI'] == drive_uris[0] for s in membership)
    for suffix, value in [('CapacityBytes', 1000), ('UncorrectedReadErrors', 7),
                          ('UncorrectedWriteErrors', 9)]:
        values = [s.value for s in samples if s.name == 'PhysicalServer_PhysicalDrive' + suffix]
        assert values == [value] * 4

    existing = [m for m in metrics if m['Name'] not in new_names
                and m['Datapoint'].startswith('Storage')]
    without_members = deepcopy(data)
    for controller in without_members['Storage']:
        for volume in controller['LogicalVolume']:
            volume.pop('MemberDrive')
    assert emit(data, existing)[1] == emit(without_members, existing)[1]

    volumes[0]['Links'] = {}
    volumes[1]['Links'] = {'Drives': [{'@odata.id': drive_uris[2]}]}
    storage, _ = await collect_storage(schema, routes)
    data['Storage'] = storage
    registry, _ = emit(data, selected)
    assert not [s for f in registry.collect() for s in f.samples if s.name.endswith('Membership')]

    # Unsupported numeric data uses the existing sentinel, never a false zero.
    for uri in drive_uris:
        routes[uri].pop('UncorrectedReadErrors')
    data['Storage'], _ = await collect_storage(schema, routes)
    registry, _ = emit(data, selected)
    assert [s.value for f in registry.collect() for s in f.samples
            if s.name.endswith('UncorrectedReadErrors')] == [999] * 4
