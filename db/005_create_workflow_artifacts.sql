ALTER TABLE workflows ADD COLUMN artifact_aware BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE workflow_dependencies ADD COLUMN is_control BOOLEAN NOT NULL DEFAULT TRUE;

ALTER TABLE workflow_task_attempts
    ADD CONSTRAINT workflow_task_attempts_scoped_id UNIQUE (workflow_id, task_id, attempt_id);

CREATE TABLE source_artifacts (
    artifact_id UUID PRIMARY KEY,
    artifact_type TEXT NOT NULL CHECK (artifact_type <> ''),
    storage_key TEXT NOT NULL UNIQUE,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (storage_key = 'sources/' || replace(artifact_id::text, '-', ''))
);

CREATE TABLE workflow_artifact_tasks (
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    parameters JSONB NOT NULL CHECK (jsonb_typeof(parameters) = 'object'),
    contract_revision TEXT NOT NULL CHECK (contract_revision <> ''),
    contract_fingerprint TEXT NOT NULL CHECK (contract_fingerprint ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (workflow_id, task_id),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_tasks (workflow_id, task_id)
);

CREATE TABLE workflow_output_specs (
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    output_name TEXT NOT NULL CHECK (output_name ~ '^[a-z][a-z0-9_-]{0,63}$'),
    artifact_type TEXT NOT NULL CHECK (artifact_type <> ''),
    PRIMARY KEY (workflow_id, task_id, output_name),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_artifact_tasks (workflow_id, task_id)
);

CREATE TABLE workflow_input_bindings (
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    input_name TEXT NOT NULL CHECK (input_name ~ '^[a-z][a-z0-9_-]{0,63}$'),
    source_artifact_id UUID REFERENCES source_artifacts (artifact_id),
    upstream_task_id TEXT,
    upstream_output_name TEXT,
    PRIMARY KEY (workflow_id, task_id, input_name),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_artifact_tasks (workflow_id, task_id),
    FOREIGN KEY (workflow_id, upstream_task_id, upstream_output_name)
        REFERENCES workflow_output_specs (workflow_id, task_id, output_name),
    FOREIGN KEY (workflow_id, task_id, upstream_task_id)
        REFERENCES workflow_dependencies (workflow_id, task_id, prerequisite_task_id),
    CHECK (
        (source_artifact_id IS NOT NULL AND upstream_task_id IS NULL AND upstream_output_name IS NULL)
        OR (source_artifact_id IS NULL AND upstream_task_id IS NOT NULL AND upstream_output_name IS NOT NULL)
    )
);

CREATE TABLE workflow_published_artifacts (
    artifact_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    attempt_id UUID NOT NULL,
    output_name TEXT NOT NULL,
    storage_key TEXT NOT NULL UNIQUE,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT workflow_published_artifacts_one_output UNIQUE (workflow_id, task_id, output_name),
    FOREIGN KEY (workflow_id, task_id, output_name)
        REFERENCES workflow_output_specs (workflow_id, task_id, output_name),
    FOREIGN KEY (workflow_id, task_id, attempt_id)
        REFERENCES workflow_task_attempts (workflow_id, task_id, attempt_id),
    CHECK (storage_key = 'published/' || replace(workflow_id::text, '-', '')
        || '/' || replace(attempt_id::text, '-', '') || '/' || output_name)
);

CREATE INDEX workflow_published_artifacts_by_attempt ON workflow_published_artifacts (attempt_id);

CREATE FUNCTION require_artifact_task_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM workflows WHERE workflow_id = NEW.workflow_id AND artifact_aware)
        AND NOT EXISTS (
            SELECT 1 FROM workflow_artifact_tasks AS def
            JOIN workflow_task_attempts AS attempt USING (workflow_id, task_id)
            WHERE def.workflow_id = NEW.workflow_id AND def.task_id = NEW.task_id
                AND attempt.status = 'succeeded'
                AND NOT EXISTS (
                    SELECT 1 FROM workflow_output_specs AS expected
                    WHERE expected.workflow_id = def.workflow_id AND expected.task_id = def.task_id
                        AND NOT EXISTS (
                            SELECT 1 FROM workflow_published_artifacts AS published
                            WHERE published.workflow_id = expected.workflow_id AND published.task_id = expected.task_id
                                AND published.output_name = expected.output_name AND published.attempt_id = attempt.attempt_id
                        )
                )
        ) THEN
        RAISE EXCEPTION USING ERRCODE = '23514',
            MESSAGE = 'Artifact task success requires a succeeded attempt with all declared outputs published';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_task_artifact_success BEFORE INSERT OR UPDATE OF status ON workflow_tasks
    FOR EACH ROW WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION require_artifact_task_publication();
