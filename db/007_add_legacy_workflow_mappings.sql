-- The jobs table and historical filesystem stay intact. These are new aliases.
CREATE TABLE legacy_upload_sources (
    upload_id UUID PRIMARY KEY,
    source_artifact_id UUID NOT NULL UNIQUE REFERENCES source_artifacts (artifact_id)
);

CREATE TABLE legacy_thumbnail_workflows (
    workflow_id UUID PRIMARY KEY,
    upload_id UUID NOT NULL REFERENCES legacy_upload_sources (upload_id),
    task_id TEXT NOT NULL DEFAULT 'thumbnail' CHECK (task_id = 'thumbnail'),
    contract_fingerprint TEXT NOT NULL CHECK (contract_fingerprint ~ '^[0-9a-f]{64}$'),
    timestamp_microseconds BIGINT NOT NULL CHECK (timestamp_microseconds BETWEEN 0 AND 86400000000),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_artifact_tasks (workflow_id, task_id)
);

CREATE INDEX legacy_thumbnail_workflows_by_request
    ON legacy_thumbnail_workflows (upload_id, contract_fingerprint, timestamp_microseconds);
