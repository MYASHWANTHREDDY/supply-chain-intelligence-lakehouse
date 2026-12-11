# Design decisions

## Catalog creation blocked on Free Edition CLI; used schemas in `workspace` instead
`databricks catalogs create` failed: `Metastore storage root URL does not exist. Default
Storage is enabled in your account. You can use the UI to create a new catalog using
Default Storage, or please provide a storage location.` The metastore (`metastores
summary`) has no storage root configured at the metastore level — Free Edition's "Default
Storage" is applied per catalog through the UI, not through the `catalogs create` API used
without `--storage-root`. Rather than block on a UI step, four schemas were created inside
the existing `workspace` catalog: `scil_bronze`, `scil_silver`, `scil_gold`, `scil_audit`.
Alternative considered: create the catalog via the workspace UI first. Rejected for now
because it adds a manual step with no functional difference (Unity Catalog governance,
managed Delta, volumes all work identically inside a schema); documented as a known,
reversible simplification.

## File upload path: CLI `databricks fs cp` into a Unity Catalog volume
The spec requires "upload small CSV/JSON/Parquet batches to an authorized Unity Catalog
managed volume using the supported UI or CLI if available." `databricks fs cp` to a
`dbfs:/Volumes/...` path worked directly — no UI step needed, and it is scriptable/
reproducible from `docs/runbook.md`.

## Bronze/Silver are metadata-driven via an in-notebook Python dict, not an external config file
The spec asks for ingestion to be "parameterized... rather than duplicating notebooks" and
driven by per-entity metadata (primary key, watermark field, expected schema). `ENTITY_SCHEMAS`
/ `ENTITY_CONFIG` dicts keyed by entity name live directly in `ingest_bronze.py` /
`merge_silver.py`, rather than being read from `config/entities.json` at runtime. Reasoning:
a bundle-deployed notebook's working directory and relative-path file access inside Unity
Catalog Workspace Files is not guaranteed to be stable across deploy locations, and for 8
entities a literal dict is simpler to read, debug and extend than a path-dependent config
loader. `config/entities.json` remains the source of truth for the *contract itself* (used
by the generator and documented in `docs/data-contracts.md`); the notebook dicts are kept in
sync with it by hand as entities are onboarded. One generic notebook handles every entity
registered in its dict — only Gold is written per-table, because dimensional/fact modeling
genuinely differs table to table.

## Silver re-scans the full Bronze table every run, rather than reading only new rows
For the data volumes in this project (hundreds to low thousands of rows per entity), a full
re-scan of Bronze costs milliseconds to seconds of Spark time but removes an entire class of
incremental-watermark bugs: the final Silver state depends only on the *set* of
(business_key, version) rows ever ingested, not on how many times or in what order the job
ran. This makes duplicate-batch replay and reruns-after-partial-failure correct for free, at
the cost of reading more data than strictly necessary per run. Documented as a scale
tradeoff: `docs/decisions.md` should be revisited if/when row counts move into the 10K-50K+
range where a true incremental Silver read (bounded by the committed watermark) would be
needed to keep runtime bounded.

## Gold SCD2 effective_from uses business event time, not pipeline wall-clock time
`effective_from` for a new dimension version is the source row's `updated_at`, not
`current_timestamp()` at the time the Gold notebook ran. This keeps the pipeline idempotent:
rerunning Gold against unchanged Silver input produces zero new rows (the attribute_hash
comparison finds nothing changed), and a late-arriving correction is placed at the point in
business time it actually took effect, not at whatever time happens to process it.

## Found during testing: Bronze duplicate-file dedup was scoped to the wrong key
First implementation of the checksum dedup check in `ingest_bronze.py` filtered
`file_manifest` by `source = batch_path AND checksum = ...`, which only caught a replay of
the *same* batch folder. The spec's duplicate-file scenario is a byte-identical file
re-appearing under a *different* upload (e.g. `batch_04_duplicate/supplier.csv`, a copy of
`batch_01_initial/supplier.csv`) — this was not caught, and the file was re-ingested into
Bronze (10 redundant rows; `batch_04_duplicate` run showed `entity_run.status = SUCCESS`
instead of `SKIPPED_DUPLICATE`). Silver's dedup-by-latest-version logic absorbed the
redundant Bronze rows without corrupting Gold (`gold_dim_supplier` rows_written stayed 0 for
that run), so there was no incorrect business result, but the checksum-dedup requirement
itself was not met. Fixed by scoping the dedup check to `file_id (entity) + checksum`,
dropping `source` from the lookup. The bad run's Bronze/audit rows were deleted before
re-running the scenario cleanly. See `docs/resume-evidence.md` for the corrected run's
evidence.
