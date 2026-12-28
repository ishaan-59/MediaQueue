-- Observations share the transition transaction. Existing rows retain NULLs.
ALTER TABLE workflow_tasks
    ADD COLUMN initial_observed_at TIMESTAMPTZ,
    ADD COLUMN first_ready_at TIMESTAMPTZ,
    ADD COLUMN queue_entered_at TIMESTAMPTZ,
    ADD COLUMN terminal_observed_at TIMESTAMPTZ;

ALTER TABLE workflow_task_attempts ADD COLUMN queue_entered_at TIMESTAMPTZ;

CREATE FUNCTION observe_workflow_task_state() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    observed TIMESTAMPTZ;
BEGIN
    IF TG_OP = 'INSERT' THEN
        observed := clock_timestamp();
        NEW.initial_observed_at := observed;
        IF NEW.status = 'queued' THEN
            NEW.first_ready_at := observed;
            NEW.queue_entered_at := observed;
        END IF;
    ELSIF NEW.status IS DISTINCT FROM OLD.status THEN
        IF NEW.status = 'queued' THEN
            observed := clock_timestamp();
            NEW.queue_entered_at := observed;
            IF OLD.status = 'blocked' THEN
                NEW.first_ready_at := observed;
            END IF;
        ELSE
            NEW.queue_entered_at := NULL;
            IF NEW.status IN ('succeeded', 'failed', 'skipped') THEN
                NEW.terminal_observed_at := clock_timestamp();
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_task_lifecycle BEFORE INSERT OR UPDATE OF status ON workflow_tasks
    FOR EACH ROW EXECUTE FUNCTION observe_workflow_task_state();

CREATE FUNCTION observe_workflow_attempt_readiness() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- The claim already owns the task row and has not changed it to running.
    SELECT task.queue_entered_at INTO NEW.queue_entered_at
    FROM workflow_tasks AS task
    WHERE (task.workflow_id, task.task_id) = (NEW.workflow_id, NEW.task_id)
        AND task.status = 'queued';
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_attempt_readiness BEFORE INSERT ON workflow_task_attempts
    FOR EACH ROW EXECUTE FUNCTION observe_workflow_attempt_readiness();
