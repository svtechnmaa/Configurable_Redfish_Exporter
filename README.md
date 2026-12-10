# Configurable Redfish Exporter

The End goal is a Prometheus exporter that can automatically create server metric base on Redfish API and JSON Metric mapping configuration.
This is a Next Generation that include two main functions:
- Redfish Collector: We collect all devices that defined in inventory and reconstruct model.
- Prometheus Exporter: We use new model from Redfish Collector to generate prometheus metrics, response them when prometheus server call.

Folder structure should as follow:
- source code
- configuration file for mapping logic from individual vendor to common YAML/JSON schema
- configuration file for mapping logic from common YAML/JSON schema to exporter metric
- deployment files

## Guide:
#### Add Readonly ILO/IDRAC Account (IMPORTANT)
You need to define a readonly account on ILO/IDRAC, We will use this account for collecting data (on sample.yml file or somewhere like that):
* Example:

  ```
  cat sample.yml

  Auth:
  Username: CHANGE_ME_USERNAME
  Password: CHANGE_ME_PASSWORD
  ...
  ```
Tips: If somecases we don't have an unique account for all ILO/IDRAC, we can define more file with: <name>.yml same with sample.yml that I defined, then we can add other account and use prometheus query with parameter: config: <name>. Check `Pull metrics from Redfish Exporter` or `Query metrics for testing` section

#### Create Exporter
There're two ways that you can use Redfish-Exporter:
* Using Container Images:
  - Pull Redfish Exporter images via `docker pull` command (if you're using docker):

    ``` bash
    docker pull ghcr.io/svtechnmaa/redfish-exporter:<version>
    ```

    Run `docker run` command if you use Docker:

    ``` bash
    docker run -d --name <your exporter name> -p 9814:9814 redfish-exporter:<version>
    ```

* Runing with source:
  - You should install python library that included in requirement.txt
  - Just run `Uvicorn` in source directory:
    
    ``` bash
    uvicorn redfish_collector.main:app --host="0.0.0.0" --port=9814 --log-config="redfish_collector/logging/logging.yml"
    ```

#### Config Structure

* Structure:

    ```
    templates/
    |-- configs
    |   |-- inventory.yml                            ### Define devices that need for collecting, you can check example
    |   |-- sample.yml                               ### Define Auth (Using Readonly ILO/IDRAC Account) - Metrics (Using to define prometheus metrics)
    |-- schemas
        |-- Common.yml                               ### Schema that get common information for all vendor server (of course with Redfish DMTF supporting)
        |-- DellPowerEdgeR630.yml                    ### Schema that get vendor information
        |-- DellPowerEdgeR650.yml                    ### ...       
        |-- DellPowerEdgeR750.yml                    ### ...
        |-- HPEProLiantGen10.yml
        |-- HPEProLiantGen9.yml
    ```

The shipped `Common.yml` also selects dedicated schemas for Fujitsu PRIMERGY
RX2540 M5/M6 and Dell PowerEdge R660. Other Dell models whose reported name
contains `PowerEdge` use `DellPowerEdge.yml` at lower priority than the existing
model-specific schemas. This family fallback targets the iDRAC9 layout; it is
best effort and does not certify every PowerEdge generation or firmware.

The new templates reuse the existing Fujitsu PRIMERGY and Dell R650 metric
mappings, with discovered chassis URIs for chassis resources. References:
[Fujitsu iRMC Redfish specification](https://support.ts.fujitsu.com/Search/SWP1249205.asp),
[Fujitsu specification public mirror, resource tree](https://manualzz.com/doc/62120219/fujitsu-out-of-band-management-and-irmc-manual),
[RX2540 M6 maintenance manual (iRMC S5)](https://manuals.ts.fujitsu.com/isc_illustrated_spares/content/RX2540_M6/pdf/rx2540m6-umm-en.pdf),
[Dell R660 technical guide (iDRAC9)](https://i.dell.com/sites/csdocuments/Product_Docs/en/poweredge-r660-technical-guide.pdf),
and [Dell iDRAC9 6.xx API](https://developer.dell.com/apis/2978/versions/6.xx/docs/0WhatsNew.md).
Public documentation establishes the controller families and resource layouts;
exact field availability still depends on firmware and installed hardware.
These additions have not been verified against live BMCs.

#### Pull metrics from Redfish Exporter
You need to have Prometheus Server or Victoria Metrics or else, change configuration on config file:
* For example:
  
    ```
    global:
      scrape_interval: 2m 
      evaluation_interval: 30s
    scrape_configs:
    - job_name: "prometheus"
      static_configs:
      - targets: ["localhost:9090"]
    - job_name: 'node_proxmox'
      scrape_interval: 3m
      scrape_timeout: 2m
      params:
        serverAddress: ['<server-idrac-or-ilo-ip>']
        config: ['sample']
      static_configs:
      - targets: ["<exporter-ip>:9814"]
    ```

#### Storage relationships in normalized output

Each `Storage` controller retains its `LogicalVolume` and `PhysicalDrive` lists.
Match a volume's `DriveReferences[*]["@odata.id"]` to `PhysicalDrive.URI` within
that same controller. HPE Gen9/Gen10 select `Links.DataDrives` first; HPE Gen11
and Dell select `Links.Drives` first (with the existing alternate selector as
fallback). Fujitsu selects `Links.Drives`.

For example, a volume with `DriveReferences: [{"@odata.id": "/drives/1"}]`
references the controller's drive with `URI: "/drives/1"`. Drive IDs alone are
not sufficient because different controllers can reuse them. HPE Gen9/Gen10 also support a collection URI in
`Links.DataDrives` (or `Links.Drives`): only the collection body is read,
without fetching its member drives again. The collection object strategy reads
the returned `Members` page; additional membership pages are not followed.
Standalone drives remain in `PhysicalDrive`, including on controllers with no
logical volumes. Missing or unsupported reference values retain the configured
missing-value sentinel; empty lists stay empty, and unresolved references remain
references. A drive without `@odata.id` has a missing URI and cannot be matched
reliably. No relationship is inferred from capacity or RAID type.

Relationships refresh with the existing Slow snapshot. Confirmed same-controller
matches produce `LogicalVolume.MemberDrive` records with `Id` (for emitter
traversal), `VolumeURI`, `DriveURI`, and numeric `Membership: 1`. Unknown,
unresolved, duplicate, and cross-controller references produce no extra samples.

The sample configuration exposes `PhysicalServer_LogicalVolumeDriveMembership`
with only `ServerAddress`, `VolumeURI`, and `DriveURI` labels. It also exposes
physical-drive capacity bytes and uncorrected read/write errors as Gauge values
with `ServerAddress` and `URI` labels. Unsupported numeric fields retain the
existing emitter's `999` sentinel; they are not reported as zero. Existing
Health, Status, and Capacity metric labels remain unchanged.

#### PR image merge gate

Configure `test_pr` as a **required status check** in the main branch protection
rule or ruleset. CI pulls `ghcr.io/svtechnmaa/redfish-exporter:pr-<PR_NUMBER>`
and requires its OCI revision label to equal the exact PR HEAD SHA. Missing,
inaccessible, unlabelled, or outdated images fail the job. After a successful
`/build`, **rerun `test_pr`**; a build does not automatically rerun this check.
New commits require a fresh build and CI verification. Fork PRs remain excluded
from the self-hosted runner. Repository settings must be configured separately.

Debug artifacts are optional local diagnostics, not shared collection state. Mount the configured root if artifacts must survive container replacement; use a separate directory per exporter process:

    ```
    volumeMounts:
    - mountPath: /opt/redfish_exporter/templates/configs
      name: exporter-config-volume
    - mountPath: /tmp/redfish-data
      name: redfish-data-volume

    ---

    volumes:
    - name: redfish-data-volume
      persistentVolumeClaim:
        claimName: redfish-data-pvc
    - name: exporter-config-volume
      configMap:
        defaultMode: 420
        items:
        - key: sample.yml
          path: sample.yml
        name: redfish-exporter-configmap
    ```
The current exporter uses hashed target/config directories beneath this root, not legacy `RawData`/`NewData` directories. Storage accounting is process-local; do not share an artifact root between workers.

#### Query metrics for testing
You can use `curl` command to query server for testing data:
* For example:

    ```bash
    curl -XGET 'http://<exporter-ip>:<exporter-port>/metrics?serverAddress=<server-ip>&config=<file name in config dir>'
    ```

Query parameters of `/metrics`:

| Parameter | Required | Description |
|-----------|----------|-------------|
| `serverAddress` | yes | IP address of the iLO/iDRAC (BMC) |
| `config` | yes | Config file name in the config dir, without `.yml` (e.g. `sample`) |
| `loglevel` | no | One of `debug`, `info` (default), `warning`, `error`. Any other value is ignored and treated as `info`. See `Debug a scrape` below |

Other way you can connect to FastAPI doc WebUI:
* For example:

    ```bash
    http://<exporter-ip>:<exporter-port>/docs
    ```

#### Debug a scrape
Data collected from vendors uses different models, so the exporter converts it to the models defined in the schema.
Two independent debug settings control these artifacts:

- `RawFastData.json` and `RawSlowData.json`: security-redacted original JSON GET responses before schema mapping, with resource URIs, timestamps, cycle ID and lane-attempt outcomes. OEM fields, nested arrays and `@odata` metadata are preserved except authentication material.
- `NormalizedData.json`: the reconstructed canonical snapshot consumed by metric emission (the legacy `NewData` equivalent). It can combine usable Fast and Slow snapshots of different ages.

Enable either or both flags and request `loglevel=debug`. Both flags default to `false`.

1. Enable debug artifacts in the `Tuning` block of **every** config file in the config dir (e.g. `sample.yml`, `sample2.yml`, ...). They are disabled by default.
   `Tuning.Debug.*` keys are process-wide: one debug store serves all configs, so the exporter refuses to start if any of them differ between config files (`FATAL: profile validation failed at startup: Process-wide Tuning.Debug.WriteNormalizedData mismatch between profiles 'sample' and 'sample2'`). A key left out counts as its default, so a file without a `Debug` block conflicts with one that sets `WriteNormalizedData: true`.

    ```yaml
    Auth:
      Username: CHANGE_ME_USERNAME
      Password: CHANGE_ME_PASSWORD
    Tuning:
      Debug:
        WriteRawData: true               # original response bodies
        WriteNormalizedData: true        # must be a YAML boolean, not "true"
        # RootDirectory: /tmp/redfish-data   # default, must be an absolute path
        # MaxFileBytes: 5242880              # default 5 MiB per file
        # MaxFilesPerTarget: 4
        # MaxTotalBytes: 104857600           # default 100 MiB in total
        # RetentionSeconds: 3600             # files older than this are purged
    Metrics:
      ...
    ```

    Restart the exporter after changing the config files.

2. Scrape the target with `loglevel=debug`:

    ```bash
    # Replace the example BMC IP with your target; exporter runs locally here.
    curl -sS 'http://127.0.0.1:9814/metrics?serverAddress=192.0.2.10&config=sample&loglevel=debug'

    # or, letting curl encode the parameters:
    curl -s -G 'http://<exporter-ip>:9814/metrics' \
      --data-urlencode 'serverAddress=<server-ip>' \
      --data-urlencode 'config=sample' \
      --data-urlencode 'loglevel=debug'
    ```

3. Read the artifacts. All three files use the same directory; normalized output is written to `<RootDirectory>/<sha256 of "<server-ip>\0<config>">/NormalizedData.json`. The directory name is a hash, never the raw IP:

    ```bash
    docker exec exporter /bin/sh -c 'ls /tmp/redfish-data/*/NormalizedData.json'

    # compute the directory name for one target/config pair
    DIR=$(printf '%s\0%s' '<server-ip>' 'sample' | sha256sum | cut -d' ' -f1)
    docker exec exporter /bin/sh -c "cat /tmp/redfish-data/$DIR/RawFastData.json"
    docker exec exporter /bin/sh -c "cat /tmp/redfish-data/$DIR/RawSlowData.json"
    docker exec exporter /bin/sh -c "cat /tmp/redfish-data/$DIR/NormalizedData.json"
    ```

Each entry in either raw artifact's `responses` array includes `resource`, derived from the
selected schema's execution context (v2 `Resources`/`Children`, or legacy
`Metadata` component names). Nested paths use dots, for example:

```json
{
  "resource": "ArrayController.PhysicalDrive",
  "uri": "/redfish/v1/Systems/1/Storage/1/Drives/1",
  "collected_at": 1796292702.6740882,
  "attempt": 2,
  "lane": "slow",
  "body": {"Id": "1", "CapacityBytes": 1000000000}
}
```

Paste the whole artifact into a JSONPath evaluator (these expressions are
also supported by the exporter's `jsonpath-ng` engine):

```text
$.responses[?(@.resource == 'Common')].body
$.responses[?(@.resource == 'MemoryDIMM')].body
$.responses[?(@.resource == 'MemoryDIMM')].body.CapacityMiB
$.responses[?(@.resource == 'ArrayController.PhysicalDrive')].body
$.responses[?(@.resource == 'Thermal')].body
```

Collection endpoints, pagination pages, members and fallback-strategy responses
carry the resource that requested them. Bootstrap/discovery observations use
`resource: null`. Names come from the selected schema, not URI patterns; a name
only appears if that schema executes it.

When an existing response is used by another resource (bootstrap System reuse
or inline children), an additional attributed entry preserves the original
`uri`, `body` and `collected_at`. Within a lane, `attempt` and `lane` also remain
unchanged. For cross-lane bootstrap reuse, the entry belongs to the consuming
lane/attempt and includes `source_lane` and `source_attempt` identifying the
original fetch. No new HTTP request occurs.
Inline children retain the **full original response**, not an extracted child
object: for example, select `.body.Fans[*]` after filtering `Thermal.Fans`.
Consequently, response-entry counts are not HTTP-request counts. These entries
share the existing file-size budget and may be omitted when capture is truncated.

Notes:
- `loglevel` applies only to that request. It does **not** change the exporter's log verbosity. Logging is configured once at startup from `redfish_collector/logging/logging.yml`. To see `DEBUG` log lines, change the level there and restart.
- Each flag independently enables its artifact. A request without `loglevel=debug` cannot start raw capture; an already opted-in cycle continues even if a normal scrape joins it.
- Raw capture starts only when a debug request creates a refresh cycle. It observes existing GETs in both schema pipelines, including bootstrap, without additional requests or forced refreshes. A debug request joining a cycle started without debug does not enable capture retroactively.
- Each lane attempt atomically rewrites only its own file (`RawFastData.json` or `RawSlowData.json`) with that lane's observations in the current cycle. A Fast refresh does not overwrite Slow data, or vice versa. Slow may finish after the HTTP response. Attempt IDs are local to each lane artifact. Repeated URI requests remain separate entries. `attempts` records lane, attempt ID, status, failed request count and timestamps. A published lane can still have optional resource failures.
- No raw response cache is kept. Requests with no eligible refresh leave both raw files unchanged. A response-cache hit can trigger an eligible Slow refresh and update only its raw file if the new cycle opts into debug capture. The file can therefore describe an older cycle: check `cycle_id`, `started_at`, `updated_at` and each response's `collected_at`. Raw capture follows the normal demand-driven refresh policy described below.
- `scope: observed_get_responses_only`, `contains_cached_responses: false` and `complete_target_snapshot: false` make the scope explicit. This is never a full BMC inventory or a claim that raw and normalized files cover identical generations. Failed/cancelled attempts can retain partial observations. `truncated` and `capture_errors` report capture limits/errors; `excluded_auth_responses` counts excluded session payloads.
- Capture memory is bounded by one configured file budget per lane plus temporary response processing. Oversized collections retain a bounded prefix marked `truncated`; the store enforces the exact final file size and total-byte limit. Writes that fail leave the previous artifact intact unless ordinary eviction has removed it. At least three file slots and sufficient total bytes are needed to retain both raw artifacts and normalized output. Smaller limits may evict another lane's file under the unchanged storage policy. Legacy `RawData.json` files are no longer updated; previous-run files remain subject to operational cleanup.
- Login/logout bodies and response headers are never captured. Authentication keys are recursively redacted, as are the active token, URL userinfo/query values and session resource identifiers. Session resource bodies are excluded. Files use mode `0600`; restrict access to the artifact volume, since hardware inventory and other non-authentication OEM data remain visible.
- Retention cleanup runs on subsequent artifact writes, not on a timer. Existing store accounting is process-local and does not scan files from previous runs; manage old files operationally and keep roots separate between workers.
- A failure to write the debug artifact is logged and never fails the scrape. Raw warnings identify `artifact=RawFastData.json` or `artifact=RawSlowData.json`. The warning carries `event=debug_artifact_write_failed`, `errno` (e.g. `EACCES`) and `stage`, which tells you which directory is unwritable without logging the path:
  - `root_directory_path`: a component of `RootDirectory` itself is missing or unwritable.
  - `root_directory`: `RootDirectory` refused to create the hashed target directory.
  - `target_directory`: the hashed target directory exists but cannot be opened or written (e.g. left behind by another UID, or a shared volume with different ownership).


#### Snapshot refresh and expiration

Slow refresh eligibility is separate from snapshot expiration:

```yaml
Tuning:
  Slow:
    RefreshIntervalSeconds: 600
    TTLSeconds: 900
    DeadlineSeconds: 90
```

`Slow.DeadlineSeconds` bounds each Slow collection attempt for targets using
that profile (the cycle's `Cycle.MaxDurationSeconds` still applies on top); an
attempt that exceeds it is recorded as a failed refresh. `Fast.DeadlineSeconds`
bounds how long a scrape waits for Fast; a late Fast result is still published
for later scrapes. Every TTL and deadline comes from the profile named by
`config`, not from the first profile loaded.

`RefreshIntervalSeconds` is a per-profile positive integer (1–86400), defaulting
to 600 seconds since the last successful Slow publication. The next scrape at
or after this age starts or joins a refresh, including on a response-cache hit.
The previous snapshot remains usable while collection runs; successful
publication replaces it and invalidates the response cache. Failed refreshes
leave its contents and expiration unchanged. After a recorded lane failure,
refresh-ahead retries wait another `RefreshIntervalSeconds` while the previous
snapshot remains usable. Cache hits also avoid rejoining queued or running Slow
work. A cache hit that arranges a new refresh also returns the cached body
without rebuilding metrics, provided the entry has not expired or been
invalidated during scheduling. Successful publication invalidates the entry so
a later scrape builds metrics from the new snapshot. Once the snapshot expires, the ordinary demand-driven refresh policy
applies again rather than serving stale data. At 900 seconds (the default TTL)
it reaches its freshness limit and is omitted once that limit is exceeded.
Cold or expired snapshots are always eligible, even if a pre-existing custom
TTL is shorter than the refresh interval. Set the interval below TTL with room
for scrape spacing and collection time to benefit from refresh-ahead.

There is no periodic polling: no scrape means no new refresh. Fast retains its
existing demand-driven expiration policy, and Fast/Slow continue to share the
existing cycle/session and priority dispatcher. Admission limits can defer a
refresh; a still-valid cached response remains available. Refresh-ahead reduces
component gaps but cannot prevent them if scrapes are too infrequent or
collection fails until TTL expires. Missing/non-list component roots are logged
once per distinct root per metric-emission invocation; affected metrics are
still skipped.
