-- One storage catalog per database schema. Bind the existing root explicitly after upgrade.
CREATE TABLE artifact_storage_config (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    namespace_id UUID NOT NULL DEFAULT gen_random_uuid(),
    root_path TEXT CHECK (root_path <> '')
);

INSERT INTO artifact_storage_config DEFAULT VALUES;

-- Validate new identifiers without stranding historical tasks on status updates.
CREATE FUNCTION guard_workflow_task_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    validate_identifiers BOOLEAN;
BEGIN
    IF TG_OP = 'INSERT' THEN
        validate_identifiers := TRUE;
    ELSE
        validate_identifiers := (NEW.task_id, NEW.operation) IS DISTINCT FROM (OLD.task_id, OLD.operation);
        IF NEW.status IS DISTINCT FROM OLD.status AND NOT (
            (OLD.status = 'blocked' AND NEW.status IN ('queued', 'skipped'))
            OR (OLD.status = 'queued' AND NEW.status = 'running')
            OR (OLD.status = 'running' AND NEW.status IN ('queued', 'succeeded', 'failed'))
        ) THEN
            RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'Illegal workflow task status transition';
        END IF;
    END IF;
    IF validate_identifiers AND (octet_length(NEW.task_id) > 256 OR NEW.task_id ~ '^[[:space:]]*$'
        OR NEW.operation COLLATE "C" !~ '^[a-zA-Z0-9][a-zA-Z0-9_.+/-]{0,95}$') THEN
        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'Invalid workflow task or operation identifier';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_task_update_guard BEFORE INSERT OR UPDATE OF task_id, operation, status ON workflow_tasks
    FOR EACH ROW EXECUTE FUNCTION guard_workflow_task_update();

CREATE FUNCTION reject_terminal_attempt_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'Terminal workflow attempt status cannot change';
END;
$$;

CREATE TRIGGER workflow_attempt_terminal_guard BEFORE UPDATE OF status ON workflow_task_attempts
    FOR EACH ROW WHEN (OLD.status <> 'running' AND OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION reject_terminal_attempt_transition();
