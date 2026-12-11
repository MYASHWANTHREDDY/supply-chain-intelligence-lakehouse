-- Audit tables: run tracking, per-entity run stats, watermarks, file-level dedupe.
-- Catalog/schema are the workspace's; see config/entities.json for the resolved names.

CREATE TABLE IF NOT EXISTS workspace.scil_audit.pipeline_run (
  run_id       STRING NOT NULL COMMENT 'Databricks job run id (job.run_id)',
  started_at   TIMESTAMP NOT NULL,
  ended_at     TIMESTAMP,
  status       STRING NOT NULL COMMENT 'RUNNING | SUCCESS | FAILED',
  error_code   STRING
) COMMENT 'One row per Lakeflow Job run of the ingestion/transform chain.';

CREATE TABLE IF NOT EXISTS workspace.scil_audit.entity_run (
  run_id        STRING NOT NULL,
  entity        STRING NOT NULL,
  stage         STRING NOT NULL COMMENT 'BRONZE | SILVER | GOLD',
  bounds        STRING COMMENT 'batch path or watermark bounds processed',
  rows_read     BIGINT,
  rows_written  BIGINT,
  rejected      BIGINT,
  status        STRING NOT NULL COMMENT 'SUCCESS | FAILED | SKIPPED_DUPLICATE',
  started_at    TIMESTAMP NOT NULL,
  ended_at      TIMESTAMP
) COMMENT 'Per-entity, per-stage row counts and outcome for each pipeline run.';

CREATE TABLE IF NOT EXISTS workspace.scil_audit.watermark (
  entity           STRING NOT NULL,
  committed_upper  STRING COMMENT 'highest source version/updated_at committed to Silver',
  last_run_id      STRING,
  updated_at       TIMESTAMP
) COMMENT 'Single-writer watermark per entity; advanced only after quality gates pass.';

CREATE TABLE IF NOT EXISTS workspace.scil_audit.file_manifest (
  source      STRING NOT NULL COMMENT 'batch directory name, e.g. batch_01_initial',
  file_id     STRING NOT NULL COMMENT 'entity name (one file per entity per batch)',
  checksum    STRING NOT NULL COMMENT 'sha256 of the file bytes',
  run_id      STRING NOT NULL,
  status      STRING NOT NULL COMMENT 'PROCESSED | QUARANTINED',
  processed_at TIMESTAMP NOT NULL
) COMMENT 'Checksum ledger used to dedupe a replayed/duplicate file upload.';
