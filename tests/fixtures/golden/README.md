# Golden pre-redesign Prometheus-text captures

These `.prom` files originate from the exact `GET /metrics` byte output of the
**pre-redesign** exporter (commit `bd5544c6c5dafc6b356b892ee5ade1e02aff6051`,
see `../legacy_source_manifest.json`), captured against a sanitized,
synthetic Redfish fixture tree via `tests/fixture_transport.py` (no live BMC,
no network). They are the compatibility contract every later phase of the
Multi-Target Redfish Redesign must reproduce byte-for-byte (constitution
Principle I / spec `SC-001`).

## Approved metric-emission correction (2026-12-05)

Both captures now additionally include `PhysicalServer_NetworkPortStatus`
and `PhysicalServer_NetworkPortHealth` samples (two added lines per file).
The normalized `PortStateCode` and `PortHealthCode` numeric fields previously
matched the legacy State/Health substring check and were incorrectly skipped.
All other captured lines are unchanged. The fixture-backed async route test in
`tests/unit/test_fast_snapshot_diagnostics.py` verifies the current complete
output without contacting a BMC.

## Requested storage metrics (2026-12-07)

The four requested storage metric families are appended to each capture:
confirmed logical-volume membership, physical-drive capacity bytes, and
uncorrected read/write errors. Expected values and URI labels come from the
synthetic fixture. All previous captured lines remain unchanged. The same
fixture-backed async route test checks the complete output.

## Approved topology label additions (2026-12-08)

Only six existing metric families change labels: PhysicalDriveHealth and
PhysicalDriveStatus append `URI`; NetworkPortStatus, NetworkPortHealth,
NetworkPortLinkStatus and NetworkPortSpeedMbps append `AdapterURI`.
Drive URI comes from the drive resource's `@odata.id`. AdapterURI is inherited
from the actual owning normalized NetworkAdapter, including inline ports whose
own URI remains `Unknown`. Join on `ServerAddress` plus drive URI or AdapterURI;
never infer ownership from capacity, MAC prefixes, or record order.

The captures were refreshed through the fixture-backed async route used by
`test_fast_snapshot_diagnostics.py`. Removing only these six added labels from
the new captures reproduces the previous files byte-for-byte: sample values,
existing labels, family metadata, ordering and unrelated families are unchanged.
Frozen legacy schemas and source references are not modified.

Adding labels changes Prometheus time-series identity. Grafana queries,
recording rules and alert rules may need to account for both old and new series
during rollout and retention. Custom metric profiles must opt into these labels.
The new AdapterURI field is reconstructed on each v2 normalized snapshot; it
does not change raw responses or legacy v1 reconstruction.

## Capture method

For each fixture, `starlette.testclient.TestClient` drove a real in-process
`GET /metrics?serverAddress=<fixture-host>&config=sample` request against the
unmodified `redfish_collector.main:app`, with `rawCollector.ClientSession`/
`TCPConnector` monkeypatched to `tests/fixture_transport.py`'s fake transport
loaded from the fixture's `fixture.yml`. The response body was written
verbatim to the matching `.prom` file. Capture command (from repo root, with
`.venv-test` active):

```
.venv-test/bin/python <ad-hoc capture script invoking
  fixture_transport.install_fixture_transport(...) then
  TestClient(app).get("/metrics", params={"serverAddress": ..., "config": "sample"})>
```

The exact reusable version of this capture logic is exercised by
`tests/contract/test_legacy_baseline.py`, which re-runs the same flow on
every test invocation and asserts byte-for-byte equality against the file
checked in here — that test *is* the durable, re-runnable form of the capture
step; there is no separate script checked into the repository.

## Files

- `hpe_gen11.prom` — HPE ProLiant DL380 Gen11 (`tests/fixtures/redfish/hpe_gen11/fixture.yml`),
  served at fixture host `192.0.2.10` (RFC 5737 TEST-NET-1, never a real
  address).
- `dell_r650.prom` — Dell PowerEdge R650 (`tests/fixtures/redfish/dell_r650/fixture.yml`),
  served at fixture host `192.0.2.20`.

## Observed pre-existing quirks preserved verbatim (not bugs introduced by this capture)

Both are genuine current-code/schema behavior, confirmed by reading
`prometheus.py`/`dataReconstruction.py`, not fixture-authoring mistakes:

- **HPE**: `PhysicalServer_MemoryDIMMStatus`/`Health`'s `Manufacturer` label
  and `PhysicalServer_powerSupplieStatus`'s `PowerOutputWatts` label are
  always `"Unknown"` — `HPEProLiantGen11.yml`'s `Data.MemoryDIMM`/`Data.Power.PowerSupplies`
  simply do not map those field names (a schema/metric-config label
  mismatch, unrelated to this feature). Separately, `HPEProLiantGen11.yml`'s
  `Data.Power.PowerControl` Id path (`$.Power.PowerControl[*].MemberId`) is
  missing the `[*]` its sibling `PowerSupplies` path has right after
  `Power` — the same class of bug as Dell's whole-`Power` gap below, but
  narrower: it silently drops only the `PowerControl` sub-key (`dataReconstructor`
  never adds it), while `PowerSupplies` still works. No shipped metric in
  `sample.yml` reads `Power.PowerControl` today, so this has no currently
  visible symptom, but the v2 migration preserves it exactly (no
  `PowerControl` child on the migrated `Power` component) rather than
  incidentally fixing it.
- **Dell R650**: `PhysicalServer_powerSupplieStatus` and
  `PhysicalServer_LastPowerOutputWatts` emit **zero series** (not even an
  `Unknown`-labeled one) — `DellPowerEdgeR650.yml`'s Power `Id` JSONPaths
  (`$.Power.PowerSupplies[*].MemberId`, `$.Power.PowerControl[*].MemberId`)
  omit the `[*]` HPE's schema uses after `Power`, so they never match against
  the raw `Power` value's actual (list-wrapped) shape; `dataReconstructor`
  therefore never populates a `Power` key, and `prometheus.py`'s
  `isinstance(..., list)` guard silently skips the metric with a `WARNING`
  log line (`Data point root is not a list: Power`) instead of emitting a
  sentinel. `IndicatorLED` is `"Unknown"` for Dell in this specific capture
  because the fixture data doesn't set an `IndicatorLED` field on the Dell
  system object — `DellPowerEdgeR650.yml`'s `Data.Common` DOES map
  `IndicatorLED: IndicatorLED` (confirmed by re-reading the shipped file);
  an earlier draft of this note incorrectly claimed the schema omits the
  mapping entirely, which is false.
  `PhysicalServer_PhysicalDriveStatus`/`Health`'s `CapacityB`/`CapacityGB`
  labels are also always `"Unknown"` for Dell — the schema maps the field as
  `CapacityBytes`, not `CapacityB`/`CapacityGB`.

These are exactly the kind of pre-existing compatibility debt
`compatibility-baseline.md` §5a/§5b already documents for other cases; this
redesign preserves them unless a future, separately-scoped and reviewed
change explicitly decides to fix them.
