"""Diagnostic fields and route outcomes, without network or real BMC access."""
import asyncio
import json
import time
from types import SimpleNamespace

import pytest

from redfish_collector.core.targets.target_state import Target, LaneState
from redfish_collector.core.targets.refresh_context import Lane
from redfish_collector.core.targets.request_execution import RequestExecutionError
from redfish_collector.routers import prometheus as router


@pytest.mark.parametrize('scenario,reason,status,snapshot_status', [
    ('wait', 'wait_deadline_exceeded', 'in_progress', 'missing_snapshot'),
    ('request', 'request_timeout', 'failed', 'missing_snapshot'),
    ('failure', 'collection_failure', 'failed', 'missing_snapshot'),
    ('expired', 'expired_snapshot', 'completed', 'expired_snapshot'),
    ('common', 'missing_common', 'completed', 'missing_common'),
    ('cycle', 'collection_deadline_exceeded', 'failed', 'missing_snapshot'),
])
@pytest.mark.anyio
async def test_diagnostic_fields(scenario, reason, status, snapshot_status, caplog):
    target = Target(('192.0.2.1', 'sample'))
    future = asyncio.get_running_loop().create_future()
    context = SimpleNamespace(lane_futures={Lane.FAST: future}, opened_at=time.monotonic()-2)
    if scenario == 'request':
        error = RequestExecutionError('secret-token')
        error.__cause__ = TimeoutError('secret-password')
        future.set_exception(error)
    elif scenario == 'failure':
        future.set_exception(ValueError('secret-password'))
    elif scenario == 'cycle':
        future.set_exception(TimeoutError('secret-password'))
    elif scenario != 'wait':
        future.set_result(None)
        target.fast = LaneState(snapshot={} if scenario == 'common' else {'Common': [{}]},
                                last_success_at=time.time()-(60 if scenario == 'expired' else 1))
    router._log_fast_snapshot_unavailable(target, context,
                                         wait_status='wait_deadline_exceeded' if scenario == 'wait' else None)
    record = caplog.records[-1]
    assert record.failure_reason == reason
    assert record.collection_status == status
    assert record.snapshot_status == snapshot_status
    assert record.target == '192.0.2.1'
    assert record.collection_duration_seconds >= 2
    assert (record.snapshot_age_seconds is None) == (scenario not in ('expired', 'common'))
    assert 'secret' not in caplog.text
    assert json.loads(record.getMessage().split('down. ', 1)[1])['failure_reason'] == reason
    future.cancel()



@pytest.mark.parametrize('outcome', ['wait', 'failure', 'common'])
@pytest.mark.anyio
async def test_route_emits_diagnostics_and_preserves_query_zero(monkeypatch, caplog, outcome):
    profile = router._resolve_profile('sample')
    target = Target(('192.0.2.1', 'sample'))
    future = asyncio.get_running_loop().create_future()
    context = SimpleNamespace(lane_futures={Lane.FAST: future}, opened_at=time.monotonic())
    registry, admission = router._get_registry(profile)
    async def get_target(key, **lane_timing):
        return target
    async def ensure(*args, **kwargs):
        return context, None, frozenset({Lane.FAST})
    async def join(*args, **kwargs):
        if outcome == 'wait':
            raise TimeoutError()
        if outcome == 'failure':
            raise ValueError('private-value')
        target.fast = target.fast.published({'Other': []})
        future.set_result(None)
    monkeypatch.setattr(registry, 'get_or_create', get_target)
    monkeypatch.setattr(router, '_get_registry', lambda profile: (registry, admission))
    monkeypatch.setattr(router, 'ensure_cycle', ensure)
    monkeypatch.setattr(router, 'join_lane', join)
    try:
        response = await router.read_all(serverAddress='192.0.2.1', config='sample', loglevel='info')
        assert response.status_code == 200
        assert b'PhysicalServer_Query{ServerAddress="192.0.2.1"} 0.0' in response.body
        records = [r for r in caplog.records if getattr(r, 'event', '') == 'fast_snapshot_unavailable']
        assert len(records) == 1
        assert records[0].failure_reason == {'wait':'wait_deadline_exceeded', 'failure':'collection_failure', 'common':'missing_common'}[outcome]
    finally:
        future.cancel()
        router._TARGET_REGISTRY = None


@pytest.mark.anyio
async def test_transport_timeout_retains_typed_cause(monkeypatch):
    from redfish_collector.core.targets import request_execution as transport
    from redfish_collector.core.targets.dispatcher import PriorityRequestDispatcher
    async def timeout(*args, **kwargs):
        raise TimeoutError('private-url-token')
    monkeypatch.setattr(transport, 'fetch_same_target', timeout)
    with pytest.raises(RequestExecutionError) as caught:
        await transport.bounded_fetch(
            None, 'https://192.0.2.1/redfish/v1', canonical_host='192.0.2.1',
            dispatcher=PriorityRequestDispatcher(capacity=1, max_queued_per_lane=4, fast_batch_limit=1),
            priority='fast', cycle_id='test', request_id='test',
            byte_budget=transport.InFlightByteBudget(capacity_bytes=1024),
            max_response_bytes=1024, max_attempts=1, timeout_seconds=1,
            backoff_base_seconds=0, backoff_cap_seconds=0, deadline=time.monotonic()+5,
        )
    assert isinstance(caught.value.__cause__, TimeoutError)


@pytest.mark.anyio
@pytest.mark.parametrize('model', ['hpe_gen11', 'dell_r650'])
async def test_fixture_scrape_preserves_other_metrics(monkeypatch, model):
    from pathlib import Path
    from fixture_transport import install_fixture_transport
    from redfish_collector.core import rawCollector
    fixtures = Path(__file__).resolve().parents[1] / 'fixtures'
    router._TARGET_REGISTRY = None
    router._VALIDATED_PROFILES = None
    install_fixture_transport(monkeypatch, rawCollector, fixtures / 'redfish' / model / 'fixture.yml',
                              host='192.0.2.10' if model == 'hpe_gen11' else '192.0.2.20')
    host = '192.0.2.10' if model == 'hpe_gen11' else '192.0.2.20'
    try:
        await router.read_all(serverAddress=host, config='sample', loglevel='info')
        target = router._TARGET_REGISTRY.targets[(host, 'sample')]
        for _ in range(500):
            if target.slow.is_usable():
                break
            await asyncio.sleep(.01)
        assert target.slow.is_usable()
        response = await router.read_all(serverAddress=host, config='sample', loglevel='info')
        body = response.body.decode()
        assert body == (fixtures / 'golden' / (model + '.prom')).read_text()
    finally:
        if router._TARGET_REGISTRY is not None:
            await router._TARGET_REGISTRY.shutdown_drain()
        router._TARGET_REGISTRY = None
