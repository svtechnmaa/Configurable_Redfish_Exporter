"""Missing component classification must not change metrics or lane state."""
import asyncio
import logging
import time
from types import SimpleNamespace

import pytest
from prometheus_client import CollectorRegistry
from redfish_collector.core.targets.target_state import Target, LaneState
from redfish_collector.core.targets.refresh_context import Lane
from redfish_collector.routers import prometheus as router


METRICS = [dict(Name=f'test_value_{i}', Description='test', Type='Gauge', Label=['Id'],
                Datapoint='Storage', Result='Value') for i in range(3)]


_CURRENT = object()


def emit(target, data=None, *, context=_CURRENT):
    if context is _CURRENT:
        context = target.active_cycle
    registry = CollectorRegistry()
    router._emit_metrics(registry, {}, target.canonical_snapshot() if data is None else data,
                         target.key[0], METRICS, target=target, cycle_context=context)
    return [s for family in registry.collect() for s in family.samples]


def events(caplog):
    return [r for r in caplog.records if getattr(r, 'event', '') == 'metric_component_unavailable']


@pytest.mark.anyio
async def test_cold_start_publication_and_cycle_dedup(caplog):
    caplog.set_level(logging.DEBUG)
    target = Target(('192.0.2.1', 'sample'), component_lanes={'Storage': 'slow'})
    target.fast = target.fast.published({'Common': [{'Id': '1'}]})
    future = asyncio.get_running_loop().create_future()
    target.active_cycle = SimpleNamespace(cycle_id='first', lane_futures={Lane.SLOW: future},
                                         accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    before = (target.fast, target.slow)
    assert emit(target) == emit(target) == []
    assert (target.fast, target.slow) == before
    assert len(events(caplog)) == 1
    assert events(caplog)[0].reason == 'collection_in_progress'
    assert events(caplog)[0].levelno == logging.DEBUG

    target.slow = target.slow.published({'Storage': [{'Id': 'disk', 'Value': 5}]})
    future.set_result(None)
    assert [s.value for s in emit(target)] == [5, 5, 5]
    assert len(events(caplog)) == 1

    # A missing component after successful publication is not warm-up,
    # even if another collection is currently running.
    target.slow = target.slow.published({})
    future = asyncio.get_running_loop().create_future()
    target.active_cycle.lane_futures[Lane.SLOW] = future
    emit(target)
    emit(target)
    assert len(events(caplog)) == 2
    assert events(caplog)[-1].reason == 'missing_component'
    assert events(caplog)[-1].levelno == logging.WARNING
    target.active_cycle = SimpleNamespace(cycle_id='second', lane_futures={Lane.SLOW: future},
                                         accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    emit(target)
    assert len(events(caplog)) == 3
    captured = target.active_cycle
    target.active_cycle = None
    emit(target, context=captured)
    assert len(events(caplog)) == 3  # cleanup does not reset dedup
    future.cancel()


@pytest.mark.anyio
@pytest.mark.parametrize('condition,reason', [
    ('failure', 'collection_failure'), ('expired', 'expired_snapshot'),
    ('malformed', 'malformed_component'), ('null', 'malformed_component'),
    ('unaccepted', 'missing_component'), ('unknown', 'missing_component'),
])
async def test_abnormal_conditions_warn_even_during_collection(caplog, condition, reason):
    caplog.set_level(logging.DEBUG)
    target = Target(('192.0.2.1', 'sample'), component_lanes={'Storage': 'slow'})
    target.fast = target.fast.published({'Common': [{'Id': '1'}]})
    future = asyncio.get_running_loop().create_future()
    target.active_cycle = SimpleNamespace(cycle_id='cycle', lane_futures={Lane.SLOW: future},
                                         accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    if condition == 'failure':
        target.slow = target.slow.failed('secret-error')
    elif condition == 'expired':
        target.slow = LaneState(snapshot={'Storage': []}, last_success_at=time.time()-60, ttl_seconds=30)
    elif condition in ('malformed', 'null'):
        target.slow = target.slow.published({'Storage': None if condition == 'null' else {'secret': 'value'}})
    elif condition == 'unaccepted':
        target.active_cycle.accepted_lanes.clear()
    else:
        target.component_lanes.clear()
    assert emit(target) == []
    emit(target)
    assert len(events(caplog)) == 1
    assert events(caplog)[0].reason == reason
    assert events(caplog)[0].levelno == logging.WARNING
    assert 'secret' not in caplog.text
    future.cancel()


@pytest.mark.anyio
async def test_future_failure_after_warmup_is_not_suppressed(caplog):
    caplog.set_level(logging.DEBUG)
    target = Target(('192.0.2.1', 'sample'), component_lanes={'Storage': 'slow'})
    target.fast = target.fast.published({'Common': [{'Id': '1'}]})
    future = asyncio.get_running_loop().create_future()
    target.active_cycle = SimpleNamespace(cycle_id='cycle', lane_futures={Lane.SLOW: future},
                                         accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    emit(target)
    future.set_exception(ValueError('private'))
    emit(target)
    emit(target)
    assert [(r.reason, r.levelno) for r in events(caplog)] == [
        ('collection_in_progress', logging.DEBUG), ('collection_failure', logging.WARNING)]


@pytest.mark.anyio
async def test_real_lane_wiring_and_publication(monkeypatch, caplog):
    from pathlib import Path
    from fixture_transport import install_fixture_transport
    from redfish_collector.core import rawCollector
    from redfish_collector.core.targets import cycle_callbacks
    caplog.set_level(logging.DEBUG)
    fixtures = Path(__file__).resolve().parents[1] / 'fixtures'
    install_fixture_transport(monkeypatch, rawCollector, fixtures / 'redfish/hpe_gen11/fixture.yml',
                              host='192.0.2.10')
    monkeypatch.setattr(router, '_TARGET_REGISTRY', None)
    monkeypatch.setattr(router, '_VALIDATED_PROFILES', None)
    release = asyncio.Event()
    original = cycle_callbacks.run_slow_lane
    async def held_slow(*args, **kwargs):
        await release.wait()
        return await original(*args, **kwargs)
    monkeypatch.setattr(cycle_callbacks, 'run_slow_lane', held_slow)
    try:
        first = await router.read_all(serverAddress='192.0.2.10', config='sample', loglevel='info')
        target = router._TARGET_REGISTRY.targets[('192.0.2.10', 'sample')]
        assert target.component_lanes['Common'] == 'fast'
        assert target.component_lanes['Storage'] == 'slow'
        assert first.status_code == 200
        cold_events = events(caplog)
        assert len(cold_events) == 6
        assert all(r.levelno == logging.DEBUG and r.reason == 'collection_in_progress' for r in cold_events)
        cycle_task = target.active_cycle_task
        release.set()
        await asyncio.wait_for(asyncio.shield(cycle_task), 5)
        assert target.slow.is_usable()
        second = await router.read_all(serverAddress='192.0.2.10', config='sample', loglevel='info')
        assert second.body != first.body  # Slow publication invalidated the cached Fast-only body.
        assert events(caplog) == cold_events
    finally:
        release.set()
        if router._TARGET_REGISTRY is not None:
            await router._TARGET_REGISTRY.shutdown_drain()


@pytest.mark.anyio
async def test_valid_unassigned_component_does_not_inherit_slow_state(monkeypatch, caplog, tmp_path):
    from pathlib import Path
    import yaml
    from fixture_transport import install_fixture_transport
    from redfish_collector.core import rawCollector
    from redfish_collector.core.schema.loader import load_schema_file
    from redfish_collector.core.targets import cycle_callbacks

    # Keep the resource and component valid, but remove the resource from both
    # collection lanes. Exercise the loader and production bootstrap mapping.
    schema_path = Path(router.templateDir) / 'schemas/HPEProLiantGen11.yml'
    document = yaml.safe_load(schema_path.read_text())
    document['Collection']['Slow']['Resources'].remove('Storage')
    path = tmp_path / 'unassigned.yml'
    path.write_text(yaml.safe_dump(document))
    schema = load_schema_file(path)
    assert 'Storage' in schema.resources and 'Storage' in schema.components
    assert 'Storage' not in schema.fast_resources + schema.slow_resources
    original = cycle_callbacks.bootstrap_and_select
    async def select(*args, **kwargs):
        bootstrap, system, _ = await original(*args, **kwargs)
        return bootstrap, system, schema
    monkeypatch.setattr(cycle_callbacks, 'bootstrap_and_select', select)
    monkeypatch.setattr(router, '_TARGET_REGISTRY', None)
    monkeypatch.setattr(router, '_VALIDATED_PROFILES', None)
    fixtures = Path(__file__).resolve().parents[1] / 'fixtures'
    install_fixture_transport(monkeypatch, rawCollector, fixtures / 'redfish/hpe_gen11/fixture.yml',
                              host='192.0.2.10')
    caplog.set_level(logging.DEBUG)
    try:
        await router.read_all(serverAddress='192.0.2.10', config='sample', loglevel='info')
        target = router._TARGET_REGISTRY.targets[('192.0.2.10', 'sample')]
        if target.active_cycle_task is not None:
            await asyncio.wait_for(asyncio.shield(target.active_cycle_task), 5)
        assert target.component_lanes['Common'] == 'fast'
        assert target.component_lanes['MemoryDIMM'] == 'slow'
        assert 'Storage' not in target.component_lanes
        for slow in (LaneState().failed('private-error'),
                     LaneState(snapshot={}, last_success_at=time.time()-60, ttl_seconds=30)):
            caplog.clear()
            target.slow = slow
            assert emit(target) == []
            record, = events(caplog)
            assert record.lane == 'unknown'
            assert record.reason == 'missing_component'
            assert record.levelno == logging.WARNING
    finally:
        if router._TARGET_REGISTRY is not None:
            await router._TARGET_REGISTRY.shutdown_drain()


@pytest.mark.anyio
async def test_late_emission_cannot_consume_new_cycle_diagnostics(caplog):
    caplog.set_level(logging.DEBUG)
    target = Target(('192.0.2.1', 'sample'), component_lanes={'Storage': 'slow'})
    target.fast = target.fast.published({'Common': [{'Id': '1'}]})
    old_future = asyncio.get_running_loop().create_future()
    new_future = asyncio.get_running_loop().create_future()
    old = SimpleNamespace(cycle_id='old', lane_futures={Lane.SLOW: old_future},
                          accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    new = SimpleNamespace(cycle_id='new', lane_futures={Lane.SLOW: new_future},
                          accepted_lanes={Lane.SLOW}, emission_log_keys=set())
    # The old request resumes after active_cycle has been replaced.
    target.active_cycle = new
    emit(target, context=old)
    assert new.emission_log_keys == set()
    emit(target, context=new)
    new_keys = new.emission_log_keys.copy()
    emit(target, context=old)
    emit(target, context=new)
    assert new.emission_log_keys == new_keys
    assert [r.cycle_id for r in events(caplog)] == ['old', 'new']
    # Classification also uses the captured future, not the new pending one.
    old_future.set_exception(ValueError('private'))
    emit(target, context=old)
    assert events(caplog)[-1].cycle_id == 'old'
    assert events(caplog)[-1].reason == 'collection_failure'
    assert new.emission_log_keys == new_keys
    # A request that attached to no cycle must not borrow the active one.
    emit(target, context=None)
    assert events(caplog)[-1].cycle_id is None
    assert events(caplog)[-1].reason == 'missing_component'
    assert new.emission_log_keys == new_keys
    new_future.cancel()
