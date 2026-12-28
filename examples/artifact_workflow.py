"""Run a synthetic artifact fan-in workflow against a dedicated demo database."""

import argparse
import io
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from artifact_storage import ArtifactStorage
from workflow_artifacts import (
    ArtifactContext, ArtifactOperation, bind_artifact_storage, get_published_artifact, register_source_artifact,
)
from workflow_engine import RetryableTaskError, WorkflowStatus, get_workflow_status, process_one_artifact_task
from workflow_spec import OperationContract, Parameter, SourceRef, TaskOutputRef, TaskSpec
from workflow_store import save_artifact_workflow


def upper(context: ArtifactContext) -> tuple[str, ...]:
    if context.parameters.get("retry_once") and context.task.attempt_number == 1:
        raise RetryableTaskError("Demo transient failure on the first uppercase attempt")
    context.output_path("out").write_bytes(context.inputs["body"].path.read_bytes().upper())
    return ("out",)


def lower(context: ArtifactContext) -> tuple[str, ...]:
    context.output_path("out").write_bytes(context.inputs["body"].path.read_bytes().lower())
    return ("out",)


def join(context: ArtifactContext) -> tuple[str, ...]:
    left = context.inputs["left"].path.read_bytes()
    right = context.inputs["right"].path.read_bytes()
    context.output_path("result").write_bytes(left + b" | " + right + b"\n")
    return ("result",)


OPERATIONS = {
    "demo.upper": ArtifactOperation(OperationContract(
        "demo.upper", "1", {"body": {"text"}}, {"out": "text"},
        {"retry_once": Parameter("boolean", required=False)},
    ), upper),
    "demo.lower": ArtifactOperation(OperationContract(
        "demo.lower", "1", {"body": {"text"}}, {"out": "text"},
    ), lower),
    "demo.join": ArtifactOperation(OperationContract(
        "demo.join", "1", {"left": {"text"}, "right": {"text"}}, {"result": "text"},
    ), join),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-root", type=Path, required=True)
    parser.add_argument("--no-retry", action="store_true", help="Skip the example transient failure")
    args = parser.parse_args()
    database_url = os.environ["DATABASE_URL"]
    storage = ArtifactStorage(args.storage_root)
    bind_artifact_storage(database_url, storage)

    operations = OPERATIONS
    source = register_source_artifact(database_url, storage, io.BytesIO(b"MediaQueue"), "text")
    workflow_id = save_artifact_workflow(database_url, [
        TaskSpec("make-upper", "demo.upper", {"body": SourceRef(source)}, {"retry_once": not args.no_retry}),
        TaskSpec("make-lower", "demo.lower", {"body": SourceRef(source)}),
        TaskSpec("combine", "demo.join", {
            "left": TaskOutputRef("make-upper", "out"), "right": TaskOutputRef("make-lower", "out"),
        }),
    ], {name: operation.contract for name, operation in operations.items()})

    with ThreadPoolExecutor(max_workers=2) as workers:
        futures = [
            workers.submit(process_one_artifact_task, database_url, storage, operations, worker_id=f"demo-{index}")
            for index in range(2)
        ]
        attempts = [future.result() for future in futures]
    while (task := process_one_artifact_task(database_url, storage, operations, worker_id="demo-drain")) is not None:
        attempts.append(task)
    for attempt in attempts:
        if attempt is not None:
            print(f"{attempt.task_id} ran as attempt {attempt.attempt_number}")

    status = get_workflow_status(database_url, workflow_id)
    result = get_published_artifact(database_url, storage, workflow_id, "combine", "result")
    if status is not WorkflowStatus.SUCCEEDED or result is None:
        raise SystemExit(f"Demo workflow {workflow_id} finished with status {status}")
    print(f"Workflow {workflow_id} {status}")
    print(f"Official artifact {result.artifact_id} at {result.path}")
    print(result.path.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
