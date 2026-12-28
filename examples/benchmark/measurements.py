"""Validate experiment spans and build trial metrics without changing the ledger."""

import json
from collections import Counter, defaultdict
from datetime import datetime
from uuid import UUID

from telemetry import SCHEMA_VERSION


SPAN_NAMES = frozenset(
    """
    api.request api.json_decode api.multipart api.workflow_representation api.workflow_read
    api.task_read api.attempt_read api.artifact_lookup api.artifact_storage_validation api.file_response
    artifact.prepare artifact.publication_copy artifact.receipt artifact.resolve
    attempt.input_context attempt.verify_pinned_contract attempt.verify_contract attempt.staging
    benchmark.trial benchmark.driver
    cli.poll cli.run cli.registry client.http db.outcome legacy.submission legacy.wait
    media.encode media.ffmpeg media.ffprobe media.preflight media.input_inspection media.parameters
    media.output_inspection media.output_verification media.probe_json media.subprocess
    recovery.poll recovery.candidate source.registration source.copy
    storage.copy_bytes storage.directory_sync storage.inspect_regular
    submission.transaction submission.rows submission.artifact_rows submission.source_lookup submission.domain_conversion
    validation.structure validation.semantics validation.contract worker.attempt worker.claim worker.handler worker.heartbeat
""".split()
)

# Value, expected count per successful production task.
TASK_STAGES = {
    "claim": ("worker.claim", "duration_ns", 1),
    "claim_connection": ("worker.claim", "connect_ns", 1),
    "claim_selection_sql": ("worker.claim", "selection_sql_ns", 1),
    "claim_driver_exit": ("worker.claim", "driver_exit_ns", 1),
    "claim_to_handler": ("worker.attempt", "claim_ack_to_handler_ns", 1),
    "input_context": ("attempt.input_context", "duration_ns", 1),
    "input_resolution": ("artifact.resolve", "duration_ns", 1),
    "handler": ("worker.handler", "duration_ns", 1),
    "ffprobe": ("media.ffprobe", "duration_ns", 2),
    "ffmpeg": ("media.ffmpeg", "duration_ns", 1),
    "output_verification": ("media.output_verification", "duration_ns", 1),
    "publication_preparation": ("artifact.prepare", "duration_ns", 1),
    "publication_copy": ("artifact.publication_copy", "duration_ns", 1),
    "completion_connection": ("db.outcome", "connect_ns", 1),
    "completion_parent_lock_sql": ("db.outcome", "parent_lock_sql_ns", 1),
    "completion_transaction": ("db.outcome", "transaction_ns", 1),
    "completion_driver_exit": ("db.outcome", "driver_exit_ns", 1),
}
COUNTS = ("written", "dropped_queue", "dropped_sink", "sampled_out")


def _integer(value):
    return type(value) is int and 0 <= value < 2**63


def _uuid(value):
    try:
        return isinstance(value, str) and UUID(value).int != 0
    except ValueError:
        return False


def _time(value):
    try:
        return isinstance(value, str) and datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _invalid(event, experiment_id):
    if (
        not isinstance(event, dict)
        or type(event.get("schema_version")) is not int
        or event["schema_version"] != SCHEMA_VERSION
    ):
        return "schema"
    if not _uuid(event.get("experiment_id")) or event["experiment_id"] != str(experiment_id):
        return "experiment_identity"
    if not (
        _uuid(event.get("process_id"))
        and _integer(event.get("pid"))
        and event["pid"] > 0
        and isinstance(event.get("role"), str)
        and event["role"]
    ):
        return "process_identity"
    if event.get("kind") == "summary":
        counts = event.get("counts")
        return (
            None
            if isinstance(counts, dict) and all(_integer(counts.get(k)) for k in COUNTS) and _time(event.get("at"))
            else "summary"
        )
    if event.get("kind") != "span" or not isinstance(event.get("name"), str) or event["name"] not in SPAN_NAMES:
        return "span_type"
    if not _uuid(event.get("span_id")) or (
        event.get("parent_span_id") is not None and not _uuid(event["parent_span_id"])
    ):
        return "span_identity"
    if not (
        _integer(event.get("start_ns"))
        and _integer(event.get("duration_ns"))
        and _time(event.get("started_at"))
        and _time(event.get("ended_at"))
        and event.get("outcome") in ("ok", "error")
    ):
        return "span_timing"
    attributes, context = event.get("attributes"), event.get("context")
    if not isinstance(attributes, dict) or not isinstance(context, dict):
        return "span_fields"
    if any(value is not None and not _integer(value) for key, value in attributes.items() if key.endswith("_ns")):
        return "phase_timing"
    name, result = event["name"], attributes.get("result")
    for key in ("workflow_id", "request_id", "attempt_id", "artifact_id"):
        if key not in context:
            continue
        if name == "api.artifact_lookup" and key in ("workflow_id", "artifact_id") and context[key] is None:
            continue
        if not _uuid(context[key]):
            return "correlation"
    if name == "api.artifact_lookup" and not (_uuid(context.get("workflow_id")) or _uuid(context.get("artifact_id"))):
        return "correlation"
    if name in ("worker.claim", "worker.attempt", "worker.handler", "db.outcome") and (
        name != "worker.claim" or result == "claimed"
    ):
        if not all(
            isinstance(context.get(key), str) and context[key] for key in ("workflow_id", "task_id", "attempt_id")
        ):
            return "attempt_correlation"
    if name in ("worker.claim", "worker.attempt", "worker.handler") and (name != "worker.claim" or result == "claimed"):
        if not (
            _integer(context.get("attempt_number"))
            and context["attempt_number"] > 0
            and all(isinstance(context.get(key), str) and context[key] for key in ("worker_id", "operation"))
        ):
            return "worker_correlation"
    if name in ("api.request", "client.http") and not _uuid(context.get("request_id")):
        return "request_correlation"
    if name == "api.request":
        if not _integer(attributes.get("request_bytes")) or not isinstance(attributes.get("route"), str):
            return "request_fields"
        if attributes.get("response_complete") is True and not all(
            _integer(attributes.get(key)) for key in ("http_status", "response_bytes", "response_send_ns")
        ):
            return "response_fields"
    if (
        name == "client.http"
        and event["outcome"] == "ok"
        and not all(_integer(attributes.get(key)) for key in ("receipt_ns", "received_bytes", "http_status"))
    ):
        return "client_timing"
    if name == "media.subprocess" and result not in ("launch_failed", None):
        if not _integer(context.get("subprocess_pid")) or not _integer(attributes.get("runtime_through_wait_ns")):
            return "subprocess_timing"
    return None


def _bad_constant(value):
    raise ValueError(f"Non-finite number {value}")


def read_spans(directory, experiment_id, expected_processes=()):
    spans, files = {}, []
    errors, counts = Counter(), Counter()
    processes = set()
    for path in sorted(directory.glob("trace-*.jsonl")):
        seal, identity, written = None, None, 0
        file_errors = Counter()
        with path.open("rb") as stream:
            for line in stream:
                try:
                    event = json.loads(line, parse_constant=_bad_constant)
                except (ValueError, UnicodeError):
                    file_errors["json"] += 1
                    continue
                reason = _invalid(event, experiment_id)
                if reason:
                    file_errors[reason] += 1
                    continue
                current = (event["process_id"], event["pid"], event["role"])
                if identity is None:
                    identity = current
                    if current[0] in processes or path.name != f"trace-{current[1]}-{current[0]}.jsonl":
                        file_errors["process_file_identity"] += 1
                    processes.add(current[0])
                if current != identity or seal is not None:
                    file_errors["file_sequence"] += 1
                elif event["kind"] == "summary":
                    seal = event["counts"]
                else:
                    written += 1
                    if event["span_id"] in spans:
                        file_errors["duplicate_span"] += 1
                    else:
                        spans[event["span_id"]] = event
        if seal is not None:
            counts.update({name: seal[name] for name in COUNTS})
            if seal["written"] != written:
                file_errors["written_count"] += 1
        errors.update(file_errors)
        files.append(
            {
                "file": path.name,
                "identity": identity,
                "bytes": path.stat().st_size,
                "sealed": seal is not None,
                "counts": seal,
                "invalid": dict(file_errors),
            }
        )
    for key, event in tuple(spans.items()):
        parent = spans.get(event.get("parent_span_id"))
        if parent and (parent["process_id"] != event["process_id"] or parent["span_id"] == key):
            errors["parent_identity"] += 1
            del spans[key]
    observed = {(f["identity"][1], f["identity"][2]) for f in files if f["identity"] is not None}
    missing_processes = sorted(set(expected_processes) - observed)
    counts_complete = bool(files) and all(f["sealed"] and not f["invalid"] for f in files)
    complete = (
        counts_complete
        and not errors
        and not missing_processes
        and not (counts["dropped_queue"] or counts["dropped_sink"])
    )
    return spans, {
        "status": "sealed" if complete else "incomplete",
        "files": files,
        "trace_bytes": sum(f["bytes"] for f in files),
        "span_count": len(spans),
        "counts_are_complete": counts_complete and not missing_processes,
        "sampled_out": counts["sampled_out"] if files else None,
        "dropped_queue": counts["dropped_queue"] if files else None,
        "dropped_sink": counts["dropped_sink"] if files else None,
        "invalid_records": sum(errors.values()),
        "invalid_reasons": dict(errors),
        "missing_processes": missing_processes,
    }


def _inherited(event, spans, key):
    # Some parents learn their workflow ID after their children have ended.
    seen = set()
    while event and event["span_id"] not in seen:
        if event["context"].get(key) is not None:
            return event["context"][key]
        seen.add(event["span_id"])
        event = spans.get(event.get("parent_span_id"))
    return None


def _sum_field(events, field, expected):
    values = [event["duration_ns"] if field == "duration_ns" else event["attributes"].get(field) for event in events]
    return sum(values) / 1e9 if len(values) == expected and all(_integer(value) for value in values) else None


def _http_stages(spans, requests, missing):
    measurements = {}
    for kind, request_ids in requests.items():
        events = [event for event in spans if event["context"].get("request_id") in request_ids]
        server = [event for event in events if event["name"] == "api.request"]
        client = [event for event in events if event["name"] == "client.http"]
        if {event["context"]["request_id"] for event in server} != set(request_ids) or len(server) != len(request_ids):
            missing.append(f"http.{kind}.server_requests")
        if {event["context"]["request_id"] for event in client} != set(request_ids) or len(client) != len(request_ids):
            missing.append(f"http.{kind}.client_requests")
        names = {"server": ("api.request", "duration_ns"), "asgi_send": ("api.request", "response_send_ns")}
        names.update(
            {
                "upload": {
                    "receive_awaits": ("api.request", "receive_wait_ns"),
                    "multipart": ("api.multipart", "duration_ns"),
                    "managed_copy": ("source.copy", "duration_ns"),
                    "registration_transaction": ("source.registration", "transaction_ns"),
                },
                "submission": {"transaction": ("submission.transaction", "transaction_ns")},
                "poll": {"status_read": ("api.workflow_read", "duration_ns")},
                "metadata": {"artifact_lookup": ("api.artifact_lookup", "duration_ns")},
                "download": {
                    "artifact_lookup": ("api.artifact_lookup", "duration_ns"),
                    "storage_validation": ("api.artifact_storage_validation", "duration_ns"),
                },
            }.get(kind, {})
        )
        for field, (name, attr) in names.items():
            metric = f"http.{kind}.{field}"
            measurements[metric] = _sum_field(
                [event for event in events if event["name"] == name], attr, len(request_ids)
            )
            if measurements[metric] is None:
                missing.append(metric)
    return measurements


def trial_measurements(directory, experiment_id, lifecycle, *, requests=None, expected_processes=(), mode="basic"):
    if mode == "off":
        spans, quality = {}, {"status": "disabled", "trace_bytes": 0, "span_count": 0}
    else:
        spans, quality = read_spans(directory, experiment_id, expected_processes)
    workflow_id = str(lifecycle.get("workflow_id"))
    tasks = lifecycle.get("tasks", [])
    ledger = {str(a["attempt_id"]): (task, a) for task in tasks for a in task["attempts"]}
    terminal = {attempt_id for attempt_id, (_, a) in ledger.items() if a["status"] != "running"}
    observed = set()
    by_attempt = defaultdict(lambda: defaultdict(list))
    scoped_counts = Counter()
    request_ids = set().union(*(requests or {}).values())
    for event in spans.values():
        context = event["context"]
        event_workflow = _inherited(event, spans, "workflow_id")
        attempt_id = _inherited(event, spans, "attempt_id")
        if attempt_id is not None and (event_workflow == workflow_id or attempt_id in ledger):
            task, a = ledger.get(attempt_id, (None, None))
            if task is None or event_workflow != workflow_id or _inherited(event, spans, "task_id") != task["task_id"]:
                quality["invalid_records"] += 1
                quality["status"] = "incomplete"
                continue
            if any(
                context.get(key) is not None and context[key] != expected
                for key, expected in (
                    ("worker_id", a["worker_id"]),
                    ("attempt_number", a["attempt_number"]),
                    ("operation", task["operation"]),
                    ("contract_fingerprint", task["contract_fingerprint"]),
                    ("contract_revision", task["contract_revision"]),
                )
            ):
                quality["invalid_records"] += 1
                quality["status"] = "incomplete"
                continue
            if event["name"] == "worker.attempt":
                observed.add(attempt_id)
            by_attempt[attempt_id][event["name"]].append(event)
        if event_workflow == workflow_id or context.get("request_id") in request_ids:
            scoped_counts[event["name"]] += 1
    missing = []
    stage_rows = []
    clean = lifecycle.get("status") == "succeeded" and all(len(task["attempts"]) == 1 for task in tasks)
    usable = quality["status"] == "sealed" and clean
    for task in tasks if clean else ():
        (attempt,) = task["attempts"]
        task_id = task["task_id"]
        values = {
            "dependency_wait": task["dependency_wait_seconds"],
            "ready_queue_wait": attempt["ready_queue_seconds"],
        }
        for metric, (name, field, count) in TASK_STAGES.items():
            value = _sum_field(by_attempt[str(attempt["attempt_id"])][name], field, count) if usable else None
            if value is None and usable:
                missing.append(f"{task_id}.{metric}")
            values[metric] = value
        stage_rows.append({"task_id": task_id, "attempt_id": attempt["attempt_id"], "seconds": values})
    http = _http_stages(list(spans.values()), requests, missing) if requests and usable else {}
    missing_attempts = sorted(terminal - observed) if mode != "off" else []
    if quality["status"] == "sealed" and (missing_attempts or missing):
        quality["status"] = "incomplete"
    quality.update(
        scoped_span_counts=dict(scoped_counts),
        missing_terminal_attempts=missing_attempts,
        missing_stage_measurements=missing,
    )
    return quality, stage_rows, http


def aggregate_occupancy(lifecycle, workers):
    makespan = lifecycle.get("observed_db_makespan_seconds")
    busy = lifecycle["analysis"].get("worker_busy_union_seconds")
    if not makespan or busy is None:
        return None
    return sum(busy.values()) / (workers * makespan)
