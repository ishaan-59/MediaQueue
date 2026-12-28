"""Read-only lifecycle reports and DAG metrics. All durations are seconds."""

import argparse
import json
import math
import os
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from telemetry import SCHEMA_VERSION
from workflow import Task, Workflow
from workflow_artifacts import OFFICIAL_ARTIFACTS_SQL
from workflow_engine import _derive_workflow_status


def longest_path(graph: Workflow, weights: dict[str, float]) -> dict:
    """Weighted longest mandatory path, including control-only edges."""
    totals, predecessors = {}, {}
    for task in graph.topological_order():
        weight = weights.get(task)
        if weight is None or not math.isfinite(weight) or weight < 0:
            return {"seconds": None, "tasks": None, "reason": "missing_or_invalid_weights"}
        predecessor = max(graph.prerequisites(task), key=totals.__getitem__, default=None)
        predecessors[task] = predecessor
        totals[task] = weight + (totals[predecessor] if predecessor is not None else 0)
    task = max(totals, key=totals.__getitem__)
    seconds = totals[task]
    reverse_path = []
    while task is not None:
        reverse_path.append(task)
        task = predecessors[task]
    return {"seconds": seconds, "tasks": list(reversed(reverse_path)), "reason": None}


def elapsed(end, start):
    if end is None or start is None or end < start:
        return None
    return (end - start).total_seconds()


def overlap(intervals):
    changes = Counter()
    for start, end in intervals:
        if elapsed(end, start) is None:
            return None
        if start < end:
            changes[start] += 1
            changes[end] -= 1
    active = peak = 0
    previous = None
    busy = concurrent = 0.0
    for instant, delta in sorted(changes.items()):
        if active:
            width = (instant - previous).total_seconds()
            busy += width
            if active > 1:
                concurrent += width
        active += delta
        peak = max(peak, active)
        previous = instant
    return {"busy_union_seconds": busy, "overlap_seconds": concurrent, "peak_active": peak}


def _queue_cause(previous, dependencies):
    if previous is None:
        return "dependencies" if dependencies else "root"
    return {"failed": "retry", "expired": "recovery"}.get(previous["status"])


def _report_analysis(tasks, status, makespan, worker_count):
    if status != "succeeded" or any(len(task["attempts"]) != 1 for task in tasks):
        return {"reason": "requires_clean_success", "critical_path": None}
    weights = {task["task_id"]: task["attempts"][0]["ledger_duration_seconds"] for task in tasks}
    graph = Workflow(Task(task["task_id"], task["operation"], tuple(task["dependencies"])) for task in tasks)
    critical = longest_path(graph, weights)
    if critical["seconds"] is None:
        return {"reason": critical["reason"], "critical_path": None}
    attempts = [task["attempts"][0] for task in tasks]
    intervals = [(attempt["started_at"], attempt["finished_at"]) for attempt in attempts]
    per_worker = defaultdict(list)
    for attempt, interval in zip(attempts, intervals, strict=True):
        per_worker[attempt["worker_id"]].append(interval)
    work = sum(weights.values())
    busy = {worker: overlap(times)["busy_union_seconds"] for worker, times in per_worker.items()}
    return {
        "reason": None,
        "critical_path": critical,
        "total_ledger_work_seconds": work,
        "attempt_overlap": overlap(intervals),
        "worker_busy_union_seconds": busy,
        "worker_utilization_fraction": (
            {worker: duration / makespan for worker, duration in busy.items()} if makespan else None
        ),
        "configured_worker_count": worker_count,
        "ideal_fixed_weight_bound_seconds": max(critical["seconds"], work / worker_count) if worker_count else None,
    }


def workflow_measurements(database_url, workflow_id, *, worker_count=None):
    """Read observations and official receipts from one PostgreSQL snapshot."""
    if worker_count is not None and (type(worker_count) is not int or worker_count <= 0):
        raise ValueError("worker_count must be a positive integer")
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        workflow = conn.execute("SELECT * FROM workflows WHERE workflow_id = %s", (workflow_id,)).fetchone()
        if workflow is None:
            raise ValueError("Workflow not found")
        tasks = conn.execute(
            """
            SELECT task.task_id, task.operation, task.status, task.initial_observed_at, task.first_ready_at,
                   task.queue_entered_at, task.terminal_observed_at,
                   definition.contract_revision, definition.contract_fingerprint,
                   ARRAY(SELECT edge.prerequisite_task_id FROM workflow_dependencies AS edge
                         WHERE (edge.workflow_id, edge.task_id) = (task.workflow_id, task.task_id)
                         ORDER BY edge.prerequisite_task_id) AS dependencies
            FROM workflow_tasks AS task LEFT JOIN workflow_artifact_tasks AS definition USING (workflow_id, task_id)
            WHERE task.workflow_id = %s ORDER BY task.position
        """,
            (workflow_id,),
        ).fetchall()
        attempts = conn.execute(
            """
            SELECT task_id, attempt_id, attempt_number, worker_id, status, failure_kind, queue_entered_at,
                   started_at, heartbeat_at, lease_expires_at, finished_at FROM workflow_task_attempts
            WHERE workflow_id = %s ORDER BY task_id, attempt_number
        """,
            (workflow_id,),
        ).fetchall()
        receipts = conn.execute(
            f"""
            WITH official AS ({OFFICIAL_ARTIFACTS_SQL})
            SELECT artifact_id, task_id, attempt_id, output_name, artifact_type, size_bytes, published_at
            FROM official WHERE workflow_id = %s ORDER BY task_id, output_name
        """,
            (workflow_id,),
        ).fetchall()

    attempts_by_task = defaultdict(list)
    claim_times = {}
    for attempt in attempts:
        history = attempts_by_task[attempt["task_id"]]
        claim_times[attempt["attempt_id"]] = attempt["started_at"]
        attempt["ready_queue_seconds"] = elapsed(attempt["started_at"], attempt["queue_entered_at"])
        attempt["ledger_duration_seconds"] = elapsed(attempt["finished_at"], attempt["started_at"])
        attempt["lease_deadline_to_authorization_seconds"] = (
            elapsed(attempt["finished_at"], attempt["lease_expires_at"]) if attempt["status"] == "expired" else None
        )
        history.append(attempt)

    for receipt in receipts:
        receipt["claim_to_metadata_write_seconds"] = elapsed(
            receipt["published_at"], claim_times[receipt["attempt_id"]]
        )

    for task in tasks:
        dependencies = task["dependencies"]
        task["dependency_wait_seconds"] = elapsed(task["first_ready_at"], task["initial_observed_at"])
        task["attempts"] = attempts_by_task[task["task_id"]]
        previous = None
        for attempt in task["attempts"]:
            attempt["queue_cause"] = (
                _queue_cause(previous, dependencies) if attempt["queue_entered_at"] is not None else None
            )
            attempt["recover_authorization_to_requeue_seconds"] = (
                elapsed(attempt["queue_entered_at"], previous["finished_at"])
                if attempt["queue_cause"] == "recovery"
                else None
            )
            previous = attempt
        task["open_queue_cause"] = (
            _queue_cause(previous, dependencies) if task["queue_entered_at"] is not None else None
        )

    status = _derive_workflow_status({task["status"] for task in tasks}, has_attempts=bool(attempts)).value
    roots = [task["first_ready_at"] for task in tasks if not task["dependencies"]]
    terminals = [task["terminal_observed_at"] for task in tasks]
    start, end = min(roots) if all(roots) else None, max(terminals) if all(terminals) else None
    makespan = elapsed(end, start)
    return {
        "workflow_id": workflow_id,
        "created_at": workflow["created_at"],
        "status": status,
        "first_root_eligibility_at": start,
        "last_terminal_write_at": end,
        "observed_db_makespan_seconds": makespan,
        "tasks": tasks,
        "artifacts": receipts,
        "analysis": _report_analysis(tasks, status, makespan, worker_count),
        "retry_summary": {
            "replacement_attempts": sum(attempt["attempt_number"] > 1 for attempt in attempts),
            "failed_attempt_ledger_seconds": [
                item["ledger_duration_seconds"] for item in attempts if item["status"] == "failed"
            ],
            "expired_attempt_ledger_seconds": [
                item["ledger_duration_seconds"] for item in attempts if item["status"] == "expired"
            ],
        },
    }


def trace_summary(directory, lifecycle, *, experiment_id=None):
    """Count raw spans and reconcile missing terminal worker spans with ledger attempts."""
    names = Counter()
    observed = set()
    files = []
    attempt_ids = {
        str(attempt["attempt_id"])
        for task in lifecycle["tasks"]
        for attempt in task["attempts"]
        if attempt["status"] != "running"
    }
    for path in sorted(Path(directory).glob("trace-*.jsonl")):
        seal = None
        invalid = count = 0
        included = experiment_id is None
        has_other_identity = False
        with path.open("rb") as stream:
            for line in stream:
                try:
                    event = json.loads(line)
                except (ValueError, UnicodeError):
                    invalid += 1
                    continue
                if not isinstance(event, dict):
                    invalid += 1
                    continue
                if event.get("experiment_id") != experiment_id and experiment_id is not None:
                    has_other_identity |= isinstance(event.get("experiment_id"), str)
                    continue
                included = True
                if seal is not None or event.get("schema_version") != SCHEMA_VERSION:
                    invalid += 1
                elif event.get("kind") == "summary" and isinstance(event.get("counts"), dict):
                    seal = event["counts"]
                elif event.get("kind") == "span" and isinstance(event.get("name"), str):
                    count += 1
                    names[event["name"]] += 1
                    if event["name"] == "worker.attempt":
                        context = event.get("context")
                        if isinstance(context, dict) and isinstance(context.get("attempt_id"), str):
                            observed.add(context["attempt_id"])
                else:
                    invalid += 1
        # A process can die after creating a trace and before writing its ID.
        if included or not has_other_identity:
            complete = (
                seal is not None
                and not invalid
                and seal.get("written") == count
                and seal.get("dropped_queue") == seal.get("dropped_sink") == 0
            )
            files.append(
                {
                    "file": path.name,
                    "bytes": path.stat().st_size,
                    "span_count": count,
                    "invalid_records": invalid,
                    "sealed": seal is not None,
                    "counts": seal,
                    "complete": complete,
                }
            )
    missing = sorted(attempt_ids - observed)
    return {
        "span_counts": dict(names),
        "files": files,
        "terminal_attempts_without_worker_span": missing,
        "trace_status": (
            "no_files" if not files else "incomplete" if missing or not all(f["complete"] for f in files) else "sealed"
        ),
    }


def json_value(value):
    return value.astimezone(UTC).isoformat() if isinstance(value, datetime) else str(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow_id", type=UUID)
    parser.add_argument("--worker-count", type=int)
    parser.add_argument("--traces", type=Path)
    args = parser.parse_args()
    db = os.getenv("DATABASE_URL")
    if not db:
        parser.error("Set DATABASE_URL to a catalog migrated through 008.")
    report = workflow_measurements(db, args.workflow_id, worker_count=args.worker_count)
    if args.traces:
        report["telemetry"] = trace_summary(args.traces, report)
    print(json.dumps(report, default=json_value, indent=2))


if __name__ == "__main__":
    main()
