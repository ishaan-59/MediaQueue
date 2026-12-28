"""Experiment-only registry instrumentation and owned media-tool supervision."""

import json
import os
import selectors
import subprocess
import sys
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import psycopg

import media.tools as tool_module
import workflow_engine
from artifact_storage import ArtifactStorage
from media.operations import create_operations
from workflow_artifacts import require_artifact_storage


EXPERIMENT_DATABASES = {"mediaqueue_test", "mediaqueue_experiments"}
SCHEMA_PREFIX = "mediaqueue_exp_"
PHASE_TIMEOUT = 25


def write_json(path, record):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(record, default=str))
    temporary.replace(path)


def read_json(path):
    return json.loads(path.read_text()) if path.exists() else None


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def check_catalog(db, workdir, expected_schema):
    suffix = expected_schema.removeprefix(SCHEMA_PREFIX)
    if expected_schema != SCHEMA_PREFIX + suffix or len(suffix) != 32 or any(c not in "0123456789abcdef" for c in suffix):
        raise ValueError("Experiments require a newly created experiment schema")
    with psycopg.connect(db) as conn:
        database, schema = conn.execute("SELECT current_database(), current_schema()").fetchone()
        if database not in EXPERIMENT_DATABASES or schema != expected_schema:
            raise ValueError("Experiment database or schema does not match its isolation record")
        return require_artifact_storage(conn, ArtifactStorage(workdir / "artifacts"))


def _hold(workdir, name):
    deadline = monotonic() + PHASE_TIMEOUT
    while not (workdir / f"release-{name}").exists():
        if (workdir / "cancel").exists() or monotonic() >= deadline:
            raise RuntimeError(f"Experiment checkpoint {name!r} was not released")
        sleep(0.02)


def observed_operations():
    """Trusted factory for the existing CLI, used only inside a private experiment."""
    workdir = Path(os.environ["MEDIAQUEUE_EXPERIMENT_DIR"]).resolve(strict=True)
    config = json.loads((workdir / "scope.json").read_text())
    if str(check_catalog(os.environ["DATABASE_URL"], workdir, config["schema"])) != config["namespace"]:
        raise ValueError("Experiment storage namespace does not match")
    mode, subset = os.environ["MEDIAQUEUE_EXPERIMENT_MODE"], os.environ["MEDIAQUEUE_EXPERIMENT_SUBSET"]
    worker_id = os.environ["MEDIAQUEUE_EXPERIMENT_WORKER"]
    trace = workdir / "trace"
    current = None
    run_tool = tool_module.run_tool

    def supervise(executable, arguments, *, timeout, stdout_limit=tool_module.STDOUT_LIMIT):
        encode = current is not None and "libx264" in arguments
        if encode and config["synchronize_encoders"] and current.task_id in ("A", "B"):
            (workdir / f"encoder-ready-{current.task_id}").touch()
            _hold(workdir, "encoders")
        invocation = trace / f"tool-{uuid4().hex}"
        request = {
            "worker_id": worker_id, "worker_pid": os.getpid(), "encode": encode,
            "executable": str(executable), "arguments": list(arguments), "timeout": timeout,
            "workflow_id": current.workflow_id if current else None, "task_id": current.task_id if current else None,
            "attempt_id": current.attempt_id if current else None,
        }
        invocation.mkdir()
        write_json(invocation / "request.json", request)
        try:
            return run_tool(
                Path(sys.executable), ["-m", "examples._media_worker", str(invocation)],
                timeout=timeout + 2, stdout_limit=stdout_limit,
            )
        except tool_module.ToolError as exc:
            finish = read_json(invocation / "finished.json")
            if finish and finish["reason"] == "deadline":
                raise tool_module.ToolTimedOut(f"{executable.name} timed out after {timeout:g}s") from exc
            raise

    tool_module.run_tool = supervise
    registry = create_operations()
    # CLI polling begins only after the registry is ready.
    (workdir / f"worker-ready-{worker_id}").touch()
    if subset == "incompatible":
        operation = registry["media.compress"]
        return {"media.compress": replace(operation, contract=replace(operation.contract, revision="experiment"))}
    if subset == "encoders":
        registry = {name: op for name, op in registry.items() if name != "media.thumbnail"}
    if subset == "thumbnails":
        registry = {"media.thumbnail": registry["media.thumbnail"]}

    def observe(handler):
        def run(context):
            nonlocal current
            current = context.task
            record = {
                "workflow_id": current.workflow_id, "attempt_id": current.attempt_id, "task_id": current.task_id,
                "worker_pid": os.getpid(), "staging": context.staging_dir, "handler_started": monotonic(),
                "inputs": {name: {"id": item.artifact_id, "key": item.storage_key, "path": item.path}
                           for name, item in context.inputs.items()},
            }
            path = trace / f"handler-{current.attempt_id}.json"
            write_json(path, record)
            try:
                if (mode, current.task_id) in {("control", "D"), ("permanent", "E")}:
                    _hold(workdir, current.task_id)
                return handler(context)
            finally:
                write_json(path, {**record, "handler_finished": monotonic()})
                current = None
        return run

    prepare = ArtifactStorage.prepare_outputs

    def observe_prepare(storage, workflow_id, task_id, attempt_id, expected, generated):
        started = monotonic()
        prepared = prepare(storage, workflow_id, task_id, attempt_id, expected, generated)
        write_json(trace / f"prepared-{attempt_id}.json", {
            "started": started, "finished": monotonic(),
            "files": [{"name": f.name, "bytes": f.size_bytes} for f in prepared.files],
        })
        if mode in ("prepared", "graceful") and task_id == "A":
            _hold(workdir, "publication")
        return prepared

    ArtifactStorage.prepare_outputs = observe_prepare
    if mode == "uncommitted":
        insert = workflow_engine._insert_prepared_outputs

        def hold_transaction(conn, prepared):
            insert(conn, prepared)
            if prepared.task_id == "A":
                ids = conn.execute(
                    "SELECT artifact_id FROM workflow_published_artifacts WHERE attempt_id = %s", (prepared.attempt_id,),
                ).fetchall()
                write_json(trace / f"inserted-{prepared.attempt_id}.json", {
                    "artifact_ids": [row[0] for row in ids], "backend_pid": conn.info.backend_pid,
                })
                _hold(workdir, "publication")

        workflow_engine._insert_prepared_outputs = hold_transaction

    return {name: replace(operation, handler=observe(operation.handler)) for name, operation in registry.items()}


def _monitor(process, progress, invocation, workdir, timeout):
    deadline = monotonic() + timeout
    buffer = b""
    first = None
    frames = 0
    reported = 0
    with selectors.DefaultSelector() as ready:
        if progress is not None:
            ready.register(progress, selectors.EVENT_READ)
        while True:
            if (workdir / "cancel").exists() or (invocation / "stop").exists():
                return "cancelled"
            if monotonic() >= deadline:
                return "deadline"
            if ready.get_map():
                if ready.select(0.02):
                    chunk = os.read(progress, 4096)
                    if not chunk:
                        ready.unregister(progress)
                        continue
                    *lines, buffer = (buffer + chunk).split(b"\n")
                    if len(buffer) > 4096:
                        raise ValueError("Invalid FFmpeg progress record")
                    for line in lines:
                        if line.startswith(b"frame="):
                            frames = int(line.split(b"=", 1)[1])
                        if line == b"progress=continue" and frames > reported and process.poll() is None:
                            now = monotonic()
                            if first is None:
                                first = now
                            reported = frames
                            write_json(invocation / "progress.json", {
                                "first": first, "last": now, "frames": frames, "supervisor_parent_pid": os.getppid(),
                            })
            else:
                if process.poll() is None:
                    sleep(0.02)
                else:
                    return "exited"


def supervise_tool(invocation):
    """Retain an actual Popen owner after worker death. Signal only that child."""
    invocation = Path(invocation)
    workdir = invocation.parent.parent
    request = json.loads((invocation / "request.json").read_text())
    (invocation / "supervising").touch()
    process = None
    reason = "error"
    with ExitStack() as files:
        try:
            if (workdir / "cancel").exists():
                reason = "cancelled"
                return 1
            command = [request["executable"], *request["arguments"]]
            progress = write_fd = None
            if request["encode"]:
                progress, write_fd = os.pipe()
                files.callback(os.close, progress)
                command[1:1] = ["-stats_period", "0.025", "-progress", f"pipe:{write_fd}"]
            try:
                process = subprocess.Popen(command, stdin=subprocess.DEVNULL, pass_fds=() if write_fd is None else (write_fd,))
            finally:
                if write_fd is not None:
                    os.close(write_fd)
            write_json(invocation / "started.json", {
                "pid": process.pid, "supervisor_pid": os.getpid(), "group": os.getpgrp(), "at": monotonic(),
            })
            reason = _monitor(process, progress, invocation, workdir, request["timeout"])
        finally:
            if process is not None:
                if process.poll() is None:
                    process.kill()
                process.wait()
            write_json(invocation / "finished.json", {
                "reason": reason, "returncode": process.returncode if process else None, "at": monotonic(),
            })
    return process.returncode if process.returncode >= 0 else 128 - process.returncode


if __name__ == "__main__":
    sys.exit(supervise_tool(sys.argv[1]))
