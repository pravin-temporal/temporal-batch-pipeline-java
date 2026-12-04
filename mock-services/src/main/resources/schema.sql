-- Staging tables written by the mock services. In-memory H2; recreated on every mock restart.

-- Written by the Extract mock: one idempotent summary row per unit (latest successful job wins).
CREATE TABLE IF NOT EXISTS STG_EXTRACT (
  batch_id       VARCHAR(64)  NOT NULL,
  partition_key  VARCHAR(64)  NOT NULL,
  item_key       VARCHAR(64)  NOT NULL,
  job_id         VARCHAR(64)  NOT NULL,
  record_count   BIGINT       NOT NULL,
  written_at     TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (batch_id, partition_key, item_key)
);

-- Written by the Transform mock: one row per unit; source_job_id must be the latest successful
-- Extract job for the unit key (P1 acceptance check).
CREATE TABLE IF NOT EXISTS STG_TRANSFORM (
  batch_id       VARCHAR(64)  NOT NULL,
  partition_key  VARCHAR(64)  NOT NULL,
  item_key       VARCHAR(64)  NOT NULL,
  job_id         VARCHAR(64)  NOT NULL,
  source_job_id  VARCHAR(64)  NOT NULL,
  record_count   BIGINT       NOT NULL,
  written_at     TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (batch_id, partition_key, item_key)
);

-- Written by recordBatchAudit via PUT /audit/batches/{batchId} (upsert).
CREATE TABLE IF NOT EXISTS BATCH_AUDIT (
  batch_id         VARCHAR(64)  NOT NULL,
  final_stage      VARCHAR(32),
  sla_status       VARCHAR(16),
  total_units      INT,
  done_units       INT,
  failed_units     INT,
  skipped_units    INT,
  records_written  BIGINT,
  total_ms         BIGINT,
  summary_json     CLOB,
  updated_at       TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (batch_id)
);
