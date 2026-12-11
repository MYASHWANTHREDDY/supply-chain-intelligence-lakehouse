# Supply Chain Intelligence Lakehouse — Databricks Free Edition

## Objective and scope
Build a new portfolio repository using the owner's existing Databricks Free Edition workspace, not a paid workspace or trial. Integrate synthetic sales, inventory, supplier, shipment and procurement data into a governed Delta lakehouse with incremental processing, dimensional models, SCD Type 2, Lakeflow Jobs and SQL analytics. This replaces the previous Fabric project. No Microsoft Fabric, OneLake, ADF, ADLS, Azure deployment or Power BI Direct Lake is required or claimed. DP-700 certification remains separate from hands-on project evidence.

## Mandatory zero-cost policy (highest priority)

The additional monetary budget is strictly $0. This overrides all earlier references to optional paid resources, approval-based spending, trials, or cloud scale runs. Approval to perform a task is not approval to spend money. Do not use paid APIs, subscriptions, hosted runners with overage charges, cloud marketplaces, or new billing accounts. Never enter payment information or upgrade a free account. Stop and report any uncertain cost or quota restriction; continue independent local work. Use existing installed tools and free/open-source dependencies. No public tunnels or exposure of local databases. Do not use external compute to evade quotas. Existing coding, Git, evidence and security rules remain in force.

## Platform constraints and official references

- Verify the signed-in workspace is Free Edition before executing any command. Use its included serverless compute and default managed storage only. No external cloud account, external locations, paid connectors or classic clusters. Do not start a trial or upgrade.
- Free Edition is quota-limited, not a production SLA. Use a single workspace, small fixtures, one sequential job run and the included small SQL warehouse. Stop after quota exhaustion; resume only when normal quota resets. No multiple accounts or quota bypass.
- Outbound connectivity is restricted. Do not require Databricks to reach localhost databases/APIs or expose them publicly. Generate data locally, then upload small CSV/JSON/Parquet batches to an authorized Unity Catalog managed volume using the supported UI or CLI if available. Local SQL/API extraction is a separate optional demo, not a verified cloud connector.
- Check supported authentication, catalog/volume privileges, notebook runtime, Jobs task types, SQL warehouse and dbt-databricks adapter before selecting dependencies. Use manual UI setup if APIs or Git integration are unavailable. Never invent artifacts or grant access to unrelated users.
- Official references: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations ; https://docs.databricks.com/gcp/en/getting-started/free-edition ; https://docs.databricks.com/aws/en/jobs/compute . Verify current capabilities in the actual workspace.

## Target architecture
Local deterministic generator (optional local SQL/API extraction) → uploaded batch files in managed volume → parameterized Bronze ingestion notebook → Silver PySpark/Delta validation and incremental MERGE → Gold managed Delta dimensions/facts/marts → Databricks SQL queries/dashboard. Lakeflow Jobs orchestrates sequential notebooks and quality gates. Unity Catalog organizes data and metadata; permission tests only where actual roles permit. dbt is an optional transformation execution path, not a requirement for paid services; use dbt Core with dbt-databricks if compatible and authorized, otherwise Spark SQL with equivalent tests and clearly labeled local dbt checks.

## Phase plan and repository layout

1. Preflight: check account, quotas, available catalog/schema/volume and SQL warehouse. Record the setup steps, no secrets. Build generator and fixtures locally.
2. Vertical slice: upload one supplier batch, create Bronze/Silver/Gold tables, run a parameterized job and query the output. Test replay before expanding.
3. Ingestion and Delta: add all source entities, manifests, quality gates, bounded incremental batches and deterministic version rules.
4. Dimensional models: SCD2, facts, historical joins, inventory snapshots and reconciliation. Verify changes and late arrivals.
5. Operations: Lakeflow Jobs dependencies, retry/recovery, catalog metadata, SQL marts and dashboards. Optional dbt integration and governance tests only after core works.
6. Evidence: run small end-to-end scenarios, record measured results, export code and actual run evidence, document limitations.

```text
src/generator/      deterministic synthetic source batches
src/extract/        optional local database/API extraction
notebooks/          parameterized ingestion, Silver, Gold and quality tasks
sql/                Delta DDL, dimensional SQL, analytics and assertions
jobs/               actual job definitions or precise UI setup instructions
config/             entity contracts and environment templates
dbt/                optional adapter-compatible models and tests
tests/              unit, fixture, integration and replay tests
docs/               architecture, runbook, evidence and decisions
benchmarks/         measured results only
```

### 3. Source data contracts and generator

| Entity | Grain / key | Required attributes |
|---|---|---|
| product | product_id | sku, category, unit_cost, active, updated_at |
| supplier | supplier_id | name, region, lead_time_days, updated_at |
| location | location_id | type, region, timezone |
| purchase_order_line | po_id + line_id | supplier_id, product_id, destination_id, ordered_qty, promised_date, status |
| shipment_line | shipment_id + line_id | po_id/line_id, product_id, shipped_qty, received_qty, ship_date, receive_date |
| sales_line | sale_id + line_id | product_id, location_id, sold_qty, unit_price, unit_cost, sale_ts, status |
| inventory_movement | movement_id | product_id, location_id, movement_type, signed_qty, event_ts, reference_id |
| inventory_opening | product_id + location_id + date | opening_qty, opening_value |

Every mutable record includes source version or reliable updated_at plus stable tie breaker. Generate referentially consistent purchase receipts, sales, returns and transfers. Transfer out/in share transfer reference and reconcile; define partial receipts and cancellations. Avoid negative stock unless specifically generated as a flagged anomaly. Include multiple batches with known expected differences, duplicate file, schema drift, late shipment, corrected order, supplier attribute changes, missing FK and invalid quantity. Generate small default fixture (hundreds/thousands) and optional scale profiles; do not commit large output files. Seeded runs must reproduce expected checksums or business aggregates.

API: GET suppliers with stable pagination/cursor and modified-since filtering, deterministic ordering, bounded page size, optional simulated 429/5xx, duplicate page and timeout. Avoid public exposure of local services. Extract API fixtures locally and upload bounded files through supported workspace ingestion. Record that direct API connectivity was not used. Document database/file/API paths separately.

### 4. Metadata-driven ingestion and run state

Create source configuration with entity, source_type, path/table, primary key, extraction mode, watermark field, expected schema, enabled flag, destination and retry policy. Parameterize Databricks notebook tasks with entity, run_id, batch path and bounds rather than duplicating notebooks. For file sources maintain checksum/object identifier; for APIs persist page evidence; for SQL capture fixed upper bound and extract `(lower, upper]` with overlap where needed. Ensure pagination cannot silently skip changed rows (document source snapshot or cursor guarantees).

Audit tables: `pipeline_run(run_id, started_at, ended_at, status, error_code)`, `entity_run(run_id, entity, bounds, rows_read, rows_written, rejected, status)`, `watermark(entity, committed_upper, last_run_id)`, `file_manifest(source, file_id, checksum, run_id, status)`. Use explicit status transitions and a single-writer policy per entity. Advance progress only after all required downstream checks pass, or document separate ingestion/publication state and replay semantics. Failed runs retain evidence, never silently reset state.

### 5. Bronze and Silver processing

Bronze stores original payload/columns plus source system, file or page ID, run ID, source version, ingestion timestamp, record hash. Append immutable batch evidence; use manifest to avoid duplicate processing. Validate schema drift: additive nullable fields may be accepted by explicit policy; breaking type/key changes quarantine and fail quality gate.

Silver managed Delta tables represent typed canonical data. PySpark transformations standardize identifiers, UTC timestamps, decimals, status values and location mappings; dedup by business key and version. Before Delta MERGE ensure exactly one source row per target key. Only newer versions replace target; deletion/cancellation behavior explicit. Keep invalid records in quarantine with reason and source metadata. Do not apply blind overwrite or full refresh as incremental substitute. Partition only after data volume/access pattern justifies it; measure file sizes and Spark performance before optimization.

Inventory movement signs: receipts and returns in positive; sales and transfers out negative; transfers in positive; adjustments signed. Cancellation and refund do not automatically imply a stock return; require actual return movement. Daily opening + signed movements = closing. Compare to independent synthetic source inventory snapshots. Test paired transfers, partial receipts and duplicate movements. Preserve unmatched or invalid references for review, not silent drop.

### Gold managed Delta tables and SQL analytics

Use Unity Catalog managed Delta tables in the available catalog, with distinct Bronze, Silver, Gold and audit schemas if authorized (otherwise a single schema with prefixes). Create staging outputs tagged by run ID, validate, and publish with supported Delta operations. SQL Warehouse is compute for querying tables, not a separate storage engine. Do not assume enforced primary/foreign keys or atomic multi-table transactions. Use a single writer and versioned publication or explicit reconciliation gates. SQL consumers must honor the committed batch/version. Use dbt Core only if the free workspace supports its adapter and authentication; otherwise implement Gold in Spark SQL and mark Databricks dbt integration unverified.

| Gold table | Grain | Design notes |
|---|---|---|
| DimProduct | product business key + version | SCD2 category/cost where justified |
| DimSupplier | supplier business key + version | SCD2 region/contract attributes |
| DimLocation | location key | warehouse/store hierarchy and region |
| DimDate | calendar day | date, month, quarter, year |
| FactSales | sales line | quantity, gross/net amount, COGS |
| FactPurchaseOrder | PO line | ordered quantity, promised date, status |
| FactShipment | shipment line | shipped/received quantity, dates |
| FactInventoryMovement | movement ID | signed quantity, value, type |
| FactInventorySnapshot | product/location/day | opening, movement, closing quantity/value |

SCD2: stable surrogate key per version, business key, attribute hash, effective_from inclusive, effective_to exclusive, current flag. Exactly one current version for active dimension; no overlaps, zero-length intervals or duplicate version keys. Use event-time/as-of fact joins, not current dimension join for historical facts. Define handling of unknown dimensions (reserved key) and later repair. Test late dimension changes and corrections; if retroactive interval surgery is outside initial scope, quarantine and explicitly document. For mutable facts use unique key and versioned upsert; recompute affected old/new date buckets. Snapshot calculation must carry forward previous closing balances and recompute subsequent affected days when historical corrections alter inventory.

Suggested dbt layering: `sources` → `stg_*` → `int_*` → `dim_*`, `fct_*`, `mart_*`. Use incremental models where adapter supports them, schema tests, custom reconciliation tests, docs and lineage. Never claim dbt running against Databricks unless actual adapter invocation succeeds. Record SQL execution results with row counts.

### 7. KPI and semantic model contract

| Metric | Definition |
|---|---|
| Stockout rate | active product/location/day with closing stock <= 0 divided by eligible active product/location/day |
| Inventory turnover | period COGS / average inventory value across comparable daily snapshots |
| Supplier lead time | receipt date minus order date for defined received lines; document partial receipts |
| On-time delivery | eligible received lines on/before promised date divided by eligible received lines |
| Fill rate | received quantity / ordered quantity for eligible lines, with cancellation policy |
| Reconciliation variance | computed closing quantity minus source closing quantity |

Handle zero denominators as blank/null, define exclusions and currency conversion policy (single currency initially). Use conformed dimensions and avoid many-to-many joins or summing inventory snapshots over dates. Create SQL queries and, if supported, a small Databricks SQL dashboard for inventory health and supplier fulfillment. Verify results against fixture expectations. No Power BI or Direct Lake requirement. Row-level access tests are optional and must use actual authorized test principals; otherwise document conceptual access policies only.

### Orchestration and operational design

Lakeflow Jobs task chain: initialize run → ingest bounded files → Bronze → Silver → validate → dimensions → facts/snapshots → reconcile → commit state. Use sequential tasks initially, explicit run parameters and bounded retries where supported. Use existing workspace serverless compute only. Record job run ID, task status, row counts and error class. Prevent concurrent processing of the same batch. Fail deterministic schema violations rather than retrying forever. A failed validation must not advance the watermark; retry same batch and inspect the committed manifest. Implement recovery after data publication but before state commit; do not claim cross-table atomicity. Document how to stop runs and safely reprocess a selected batch. Use SQL queries to inspect audit tables and actual Jobs UI for monitoring.

### Governance and security

Use managed catalog objects, meaningful table comments, explicit table grains and source lineage documentation. Inspect actual grants and permitted schema creation. Do not create service principals, paid identity integrations or external storage; do not claim permission administration if only the owner's default access exists. Never commit tokens, host credentials or account identifiers. Use synthetic data only. If workspace supports separate test principals, demonstrate permitted/denied access without exposing data; otherwise mark this optional check blocked.

### Testing, scale and release gates

| Scenario | Required result |
|---|---|
| Initial load | expected counts and business totals |
| Duplicate batch/file | no duplicate business rows or history |
| Newer and stale update | newer wins; stale cannot overwrite |
| Invalid key or schema | quarantine/fail as defined; no silent loss |
| SCD2 supplier change | one current version, nonoverlapping intervals, correct historical join |
| Late shipment or inventory correction | affected dates recomputed; closing balances reconcile |
| Partial receipt/return/transfer | quantity and signed movement invariants hold |
| Failure before commit | prior committed progress remains unchanged |
| Failure after publish | rerun recognizes published version; no duplicate facts |
| Full vs incremental | equal normalized business state and KPI totals |
| Job run | actual task execution, retries/recovery evidence |

Start with hundreds or thousands of records, then 10K–50K if quota allows. No mandatory million-row test. Record runtime, row counts, affected rows, full/incremental equivalence, rejected records, reconciliation and recovery. Keep local versus workspace results distinct. Do not artificially inflate volume or report quota estimates as measurements. If the workspace cannot run a stage within free limits, mark it blocked and preserve reproducible local tests without representing them as Databricks execution.

### Definition of done

- Actual Free Edition run: uploaded synthetic batch, parameterized notebooks, Bronze/Silver/Gold managed Delta tables, incremental MERGE and deterministic deduplication, SCD2 with as-of joins, quality and inventory reconciliation, and Lakeflow Jobs execution.
- SQL Warehouse query results and dashboard if available; actual job failure/retry or documented manual rerun with verified state.
- Reproducible local generator and tests, concise README, setup/cleanup instructions, architecture diagram, actual metrics, evidence ledger and interview notes.
- Optional: dbt-databricks execution, additional access tests, SQL dashboard, Git integration and larger benchmark. Do not block core delivery on these; mark unavailable capabilities honestly.
- No paid resources, no Fabric-specific claims, no Azure-specific deployment claims. The owner should be able to explain and reproduce the project.

## Working rules (apply throughout)
- Inspect the repository, current branch, README, dependency files, tests and existing conventions before changing anything. Run `git status` and preserve unrelated user changes. For existing projects, make targeted upgrades; do not rewrite working components or discard history.
- Produce straightforward, maintainable code with descriptive names, small functions and comments explaining non-obvious decisions. Avoid unnecessary abstractions, generic boilerplate, decorative README text, and gratuitous dependencies. Follow existing style and lint rules.
- Work in small, independently testable phases. Run relevant tests before each commit; report exact commands and results. Do not claim a test, deployment, benchmark or feature succeeded unless it actually did. Mark blocked work explicitly.
- Use short, natural, imperative Git commit messages (e.g. `add watermark tracking`, `fix replay duplicates`, `test late updates`). One logical change per commit. Do not add Claude/AI co-author trailers, assistant signatures or generated-by footers to commits or docs. Preserve existing author configuration and attribution; do not rewrite history, backdate commits, impersonate anyone or fabricate activity. Do not push without explicit approval.
- Keep README concise and project-specific: problem, architecture, setup, run commands, tests, actual results, tradeoffs and limitations. Do not invent metrics, screenshots or cloud runs. Leave a short handoff with files changed, design decisions, unresolved issues and commands for reproducing results. The owner should be able to inspect, run and explain every component; do not obscure AI assistance or misrepresent authorship if asked.
- Use synthetic or properly licensed public data only. Never commit secrets, credentials, personal data, tokens, local configuration or large generated data. Provide `.env.example` and sensible `.gitignore` entries. Use least privilege. Never provision paid resources. Use the existing Free Edition workspace only. Obtain approval before destructive operations.
- Verify version compatibility against official documentation before selecting dependencies. Pin tested versions. Where access, hardware or credentials are unavailable, implement and test what is possible locally; clearly separate mocked tests from actual service tests. Do not replace required services with silent mocks.


## Execution protocol for the coding agent

1. Read this entire specification before editing. Inspect current branch, uncommitted changes, tree, dependency manifests, configuration, tests and actual entry points. Do not assume suggested paths exist.
2. Create `docs/implementation-plan.md` with a gap analysis: requirement, current implementation, proposed change, verification command, and status. Mark each requirement `existing-verified`, `planned`, `implemented-unverified`, `verified`, or `blocked`. Record existing failing tests separately.
3. Implement one vertical slice at a time: small fixture, core behavior, failure path, then integration. Do not scaffold every module before validating the first slice. Prefer existing interfaces and dependencies.
4. At each phase, run the relevant checks, inspect the diff and update the plan. If a dependency or cloud feature is unavailable, preserve the intended contract and document the blocker. Do not silently substitute a mock for an actual integration. Continue with independent local work.
5. Commit only reviewed logical changes; use short natural messages, ideally 3–7 words, such as `add batch audit table`, `fix stale update handling`, `test failed publish recovery`. No AI co-author trailers or generated-by footers. Do not fabricate authorship or contributions, alter author identity, backdate commits, rewrite history, or push without approval.
6. Paid provisioning is prohibited. Obtain approval before destructive operations. Do not place secrets or real customer data in code, logs, screenshots or Git.
7. End with a handoff that lists exact commands, changed files, actual pass/fail/skip counts, remaining issues and reproduction steps. Do not say the whole project is complete if a required phase is unverified.

### Shared engineering standards

- UTC timestamps in storage; explicit business timezone for date-based metrics. Use decimal/fixed-point money, never floating point for financial totals. Define null handling, stable keys, version ordering and deletion semantics in data contracts.
- Keep environment configuration separate from application code. Provide `.env.example` with fake values, pinned compatible dependencies, reproducible setup and cleanup commands. Use structured logs with run ID, component, duration, outcome and counts; no sensitive row payloads.
- Use deterministic seeded fixtures with known expected outputs. Unit tests should not require cloud credentials; integration tests must exercise real dependencies when explicitly enabled. Label test tiers. Never convert failed assertions to skips to obtain a green build.
- CI on pull requests/pushes: formatting/lint where configured, unit tests, SQL/dbt compilation where feasible, and optional integration job with explicit service requirements. Keep credentials in approved secret storage. Use the repository's existing CI platform.
- Maintain a concise README plus `docs/architecture.md`, `docs/data-contracts.md`, `docs/runbook.md`, `docs/decisions.md`, and `benchmarks/README.md` (adapt names to existing structure). Decisions should state alternatives, rationale and limitations. Avoid duplicate documentation or generic filler.
- Benchmark with fixed seed and repeatable configuration, report environment and actual results, retain compact machine-readable measurements. Do not report targets as achievements. Include baseline and changed implementation when comparable, and note confounders.
- Final quality gate: fresh setup instructions are tested where possible, no secrets or oversized generated datasets staged, all relevant tests pass or failures are explicitly documented, existing functionality is preserved, and resume-ready bullets describe only verified outcomes.

### Phase handoff format

For every phase record: objective; files changed; exact commands executed; actual results; unresolved risks; next step. Include an acceptance checklist with evidence paths rather than unchecked claims. The owner must be able to explain the data flow, key design tradeoffs, debugging steps and performance measurements.


## Final execution priorities and resume evidence

This section supplements the existing requirements; it does not replace the architecture, contracts, tests, or working rules above. Use it to prioritize delivery and decide which claims are supported by actual execution.

### Scope control

- Deliver a working vertical slice before expanding scale or adding optional integrations. Complete correctness, recovery and reproducibility gates before tuning performance.
- Do not introduce unrelated technologies, rebuild working components, or create unnecessary frameworks. Reuse existing modules, tests, documentation and CI configuration.
- Keep commits small and logical, with short natural messages. Preserve Git history and author settings; no automatic AI co-author trailers. Never manufacture commit history or misrepresent contributions.
- Do not spend money under any circumstances. Obtain approval before pushing changes or performing destructive operations. Do not publish secrets or sensitive data.
- If an integration is blocked, record the precise dependency, permission or capacity issue and the next verification step. Continue independent work, but do not label mocked or local substitutes as verified cloud integrations.

### Evidence ledger and handoff

Maintain a compact evidence ledger in `docs/resume-evidence.md` (or an existing equivalent). For each resume-relevant capability record: claim, implementation path, verification command, test or run ID, result, environment, date, Git revision, limitations, and status (`verified`, `implemented-unverified`, `planned`, `blocked`). Historical results must be clearly distinguished from new results. Never mark a claim verified based only on code inspection or a generated screenshot.

Reuse existing documentation; do not create parallel files that repeat it. Ensure the repository has discoverable equivalents of architecture, implementation plan, data contracts, decisions, testing/runbook, benchmark summary and interview notes. Link them from a concise README. Keep benchmark evidence in a compact machine-readable format plus a human-readable summary; redact account identifiers and credentials.

| Claim | Minimum evidence |
|---|---|
| Incremental processing | Executed initial and changed batches; normalized target comparison with reference rebuild |
| Idempotency | Replay the same input; assert stable business keys, values and audit behavior |
| Orchestration | Actual DAG/pipeline run with dependencies and failure state; distinguish compilation from execution |
| Performance improvement | Comparable baseline and changed run, configuration, metric definition and measured result |
| Data quality | Positive and negative fixtures, actual assertion results and reconciliation output |
| Cloud integration | Actual service execution evidence; distinguish local, mocked and cloud tests |
| Governance | Documented permissions and actual access tests where available; no blanket compliance claims |

### Final release gate

- Run the relevant regression suite, integration checks and reproducible demonstration from documented commands. Record pass/fail/skip counts and unresolved failures.
- Verify every README and resume-facing metric against the evidence ledger. Do not copy proposed targets into achievements or reuse historical results as new benchmarks.
- Provide a short owner walkthrough: source record, transformation, target record, failure and recovery, key architectural trade-off, and how to rerun the demonstration.
- Keep optional work explicitly deferred instead of blocking a verified core implementation. Required resume capabilities that remain blocked must be omitted from completed-work claims.
- Provide the owner with a final list of supported resume bullets and any unsupported statements to remove. No fabricated results, deployment claims or authorship claims.

### Interview and resume handoff
Explain managed storage versus SQL Warehouse compute, Delta transaction boundaries, idempotent MERGE, business keys, SCD2 effective intervals, as-of joins, inventory reconciliation, watermark commit ordering, Jobs retries and Free Edition limitations. Provide one traced synthetic batch and one failure/recovery walkthrough. Suggested resume claims only after actual verification: developed a Databricks lakehouse integrating sales, inventory, supplier and shipment batches with parameterized PySpark ingestion and medallion architecture; implemented incremental Delta processing, SCD2 dimensional models, quality checks and Lakeflow Jobs orchestration for supply chain analytics. Do not imply Azure deployment or production scale. Include dbt only where verified and add real repository link when available.
