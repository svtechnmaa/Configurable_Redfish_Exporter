## Raw response resource identification

- Add schema-defined `resource` names to raw response entries, including nested paths, with `null` for bootstrap/discovery.
- Attribute collection pages, members, fallback strategies and reused responses in both schema pipelines without extra HTTP requests. Reused entries preserve the original full body and collection metadata.
- Document and test JSONPath resource filters; retain existing redaction, capture limits, caching and metric output.

## Raw response debug artifacts

- Implement `Tuning.Debug.WriteRawData` for debug-started refresh cycles across legacy and v2 schemas, reusing collected GETs without extra Redfish requests.
- Write bounded, redacted `RawData.json` beside independently enabled `NormalizedData.json`, with cycle/lane provenance, timestamps and explicit partial/truncated capture semantics. Cache hits leave raw artifacts unchanged.
- Preserve scrape availability on capture/write failures and reject individual artifacts exceeding the total storage limit.
- Replace obsolete `RawData`/`NewData` directory guidance with hashed target/config paths and document retrieval, redaction and lifecycle limitations.

# ChangeLogs

## Version: 1.0 
### Date: 24/07/2024
### Maintainer: Freezing
Finally, the first version created with many issues (I think so :D), include:
- Schemas: Define new data model from old data collected by Redfish API (HPEiLO/iDRAC)
- Configs: Define metrics collection for prometheus exporter

## Version: 2.x.x
### Date: 12/08/2025
### Maintainer: Freezing
Maybe we can use this version for a long time:
- Drop user/pass params when curl, it's too ridiculous :D
- we can extend more workers for improving performance

## Version: 2.3.0
### Date: 02/11/2026
### Maintainer: Freezing
- Debug artifacts: opt-in normalized snapshot via `loglevel=debug` + `Tuning.Debug.WriteNormalizedData`, written to a hashed per-target/config directory under `Tuning.Debug.RootDirectory` (see README "Debug a scrape")
- Debug artifacts: a failed write now logs `errno` and `stage` (`root_directory_path` / `root_directory` / `target_directory`) to pinpoint the unwritable directory
- Deps: bump aiohttp 3.14.3 -> 3.14.4
- CI: all jobs run on the in-cluster `falcon` runner; fork PRs are skipped; PR images are built on a `/build` comment and pushed as `pr-<PR_NUMBER>`