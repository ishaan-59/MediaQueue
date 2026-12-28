-- Apply inside one transaction with the workflow engine stopped.
LOCK TABLE workflow_tasks IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM workflow_tasks WHERE status = 'running') THEN
        RAISE EXCEPTION USING
            ERRCODE = '55000',
            MESSAGE = 'Running workflow tasks must be resolved before adding execution attempts',
            HINT = 'Stop claims, drain active workers, and review any abandoned running tasks before retrying.';
    END IF;
END;
$$;

ALTER TABLE workflow_tasks ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 3
    CHECK (max_attempts > 0);

CREATE TABLE workflow_task_attempts (
    attempt_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
    worker_id TEXT NOT NULL CHECK (char_length(worker_id) BETWEEN 1 AND 128),
    started_at TIMESTAMPTZ NOT NULL,
    heartbeat_at TIMESTAMPTZ NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'expired')),
    failure_kind TEXT,
    error TEXT CHECK (char_length(error) BETWEEN 1 AND 256),
    UNIQUE (workflow_id, task_id, attempt_number),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_tasks (workflow_id, task_id),
    CHECK (heartbeat_at >= started_at),
    CHECK (lease_expires_at > heartbeat_at),
    CHECK (finished_at >= heartbeat_at),
    CHECK ((status = 'running') = (finished_at IS NULL)),
    CHECK ((status IN ('failed', 'expired')) = (failure_kind IS NOT NULL)),
    CHECK ((status IN ('failed', 'expired')) = (error IS NOT NULL)),
    CHECK (failure_kind IS NULL
        OR (status = 'expired' AND failure_kind = 'lease_expired')
        OR (status = 'failed' AND failure_kind IN ('transient', 'permanent', 'unsupported', 'unexpected'))),
    CHECK (status <> 'expired' OR finished_at >= lease_expires_at),
    CHECK (status NOT IN ('succeeded', 'failed') OR finished_at < lease_expires_at)
);

CREATE UNIQUE INDEX workflow_task_attempts_one_running
    ON workflow_task_attempts (workflow_id, task_id) WHERE status = 'running';

CREATE INDEX workflow_task_attempts_running_lease
    ON workflow_task_attempts (lease_expires_at, attempt_id) WHERE status = 'running';
