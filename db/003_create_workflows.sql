CREATE TABLE workflows (
    workflow_id UUID PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE workflow_tasks (
    workflow_id UUID NOT NULL REFERENCES workflows (workflow_id),
    task_id TEXT NOT NULL CHECK (task_id <> ''),
    operation TEXT NOT NULL CHECK (operation <> ''),
    position INTEGER NOT NULL CHECK (position >= 0),
    status TEXT NOT NULL,
    PRIMARY KEY (workflow_id, task_id),
    UNIQUE (workflow_id, position),
    CONSTRAINT workflow_tasks_status_check
        CHECK (status IN ('blocked', 'queued', 'running', 'succeeded', 'failed', 'skipped'))
);

CREATE TABLE workflow_dependencies (
    workflow_id UUID NOT NULL,
    task_id TEXT NOT NULL,
    prerequisite_task_id TEXT NOT NULL,
    PRIMARY KEY (workflow_id, task_id, prerequisite_task_id),
    FOREIGN KEY (workflow_id, task_id)
        REFERENCES workflow_tasks (workflow_id, task_id),
    FOREIGN KEY (workflow_id, prerequisite_task_id)
        REFERENCES workflow_tasks (workflow_id, task_id),
    CHECK (task_id <> prerequisite_task_id)
);

CREATE INDEX workflow_dependencies_by_prerequisite
    ON workflow_dependencies (workflow_id, prerequisite_task_id, task_id);
