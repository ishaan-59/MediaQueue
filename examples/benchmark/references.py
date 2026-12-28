"""Serial reference paths using the production operation definitions and arguments."""

from time import perf_counter_ns
from uuid import UUID, uuid4

from examples.media_workload import OUTPUTS, parallel_specs, verify_media
from media.operations import CONTRACTS, VIDEO_TYPE, create_operations
from media.tools import ToolError
from workflow_artifacts import Artifact, ArtifactContext
from workflow_engine import ClaimedTask
from workflow_spec import SourceRef, validate_workflow


SOURCE_PLACEHOLDER = "@source"


def request_body(source_id, workload):
    """The complete seven-task graph in API representation."""
    return {
        "tasks": [
            {
                "task_id": spec.task_id,
                "operation": spec.operation,
                "inputs": {
                    slot: (
                        {"kind": "source", "artifact_id": str(ref.artifact_id)}
                        if isinstance(ref, SourceRef)
                        else {"kind": "task_output", "task_id": ref.task_id, "output_name": ref.output_name}
                    )
                    for slot, ref in spec.inputs.items()
                },
                "parameters": spec.parameter_data(),
                "control_dependencies": list(spec.control_dependencies),
            }
            for spec in parallel_specs(source_id, workload)
        ]
    }


def graph_definition(workload):
    tasks = request_body(UUID(int=0), workload)["tasks"]
    for task in tasks:
        if task["inputs"]["video"]["kind"] == "source":
            task["inputs"]["video"]["artifact_id"] = SOURCE_PLACEHOLDER
        contract = CONTRACTS[task["operation"]]
        task["contract_revision"] = contract.revision
        task["contract_fingerprint"] = contract.fingerprint
    return tasks


class _Capture:
    def __init__(self, tools):
        self.tools = tools
        self.arguments = []

    def __getattr__(self, name):
        return getattr(self.tools, name)

    def run_ffmpeg(self, arguments):
        self.arguments.append(tuple(arguments))
        return self.tools.run_ffmpeg(arguments)


def _setup(root, source, workload):
    source_artifact = Artifact(uuid4(), VIDEO_TYPE, "source", source.stat().st_size, source)
    specs = parallel_specs(source_artifact.artifact_id, workload)
    graph = validate_workflow(specs, CONTRACTS, {source_artifact.artifact_id: VIDEO_TYPE})
    paths = {spec.task_id: root / spec.task_id / OUTPUTS[spec.task_id] for spec in specs}
    for path in paths.values():
        path.parent.mkdir()
    # One serial slot picks the lowest-ID ready task. The fixed workload's
    # topological order matches that order and is checked in the test suite.
    by_id = {spec.task_id: spec for spec in specs}
    return source_artifact, [by_id[task_id] for task_id in graph.topological_order()], paths


def _run(root, source, workload, registry=None, invoke=None):
    source_artifact, specs, paths = _setup(root, source, workload)
    artifacts, task_seconds = {}, {}
    workflow_id = uuid4()
    started = perf_counter_ns()
    for spec in specs:
        task_id = spec.task_id
        destination = paths[task_id]
        began = perf_counter_ns()
        if invoke:
            invoke(task_id, paths)
        else:
            operation = registry[spec.operation]
            inputs = {
                slot: source_artifact if isinstance(ref, SourceRef) else artifacts[ref.task_id]
                for slot, ref in spec.inputs.items()
            }
            context = ArtifactContext(
                ClaimedTask(workflow_id, task_id, spec.operation, uuid4(), 1, "serial-reference"),
                spec.parameter_data(),
                inputs,
                destination.parent,
                operation.contract.outputs,
            )
            if tuple(operation.handler(context)) != (destination.name,):
                raise ValueError("Production handler returned an unexpected reference output")
        task_seconds[task_id] = (perf_counter_ns() - began) / 1e9
        artifacts[task_id] = Artifact(
            uuid4(),
            CONTRACTS[spec.operation].outputs[destination.name],
            destination.relative_to(root).as_posix(),
            destination.stat().st_size,
            destination,
        )
    seconds = (perf_counter_ns() - started) / 1e9
    return artifacts, {"reference_seconds": seconds, "task_seconds": task_seconds}


def _verify(tools, workload, source, artifacts):
    for artifact in artifacts.values():
        artifact.path.chmod(0o444)
    return verify_media(tools, workload, source, artifacts, generated=True)


def capture_plan(tools, source, workload, root):
    """Run an untimed, verified production reference and remove paths from its commands."""
    capture = _Capture(tools)
    registry = create_operations(capture)
    artifacts, _ = _run(root, source, workload, registry=registry)
    verified = _verify(tools, workload, source, artifacts)
    paths = {str(source): SOURCE_PLACEHOLDER} | {
        str(artifact.path): f"@output:{task_id}" for task_id, artifact in artifacts.items()
    }
    if len(capture.arguments) != len(artifacts):
        raise ValueError("Expected one FFmpeg transformation per production task")
    commands = {}
    for task_id, arguments in zip(artifacts, capture.arguments, strict=True):
        if paths.get(arguments[-1]) != f"@output:{task_id}":
            raise ValueError("Captured FFmpeg command does not produce the expected output")
        commands[task_id] = [paths.get(argument, argument) for argument in arguments]
    return commands, verified


def run_reference(path, tools, source, workload, root, *, registry, commands):
    def direct(task_id, paths):
        locations = {SOURCE_PLACEHOLDER: str(source)} | {
            f"@output:{name}": str(destination) for name, destination in paths.items()
        }
        result = tools.run_ffmpeg([locations.get(argument, argument) for argument in commands[task_id]])
        if result.diagnostics:
            raise ToolError("Reference FFmpeg produced diagnostics")

    artifacts, timing = _run(root, source, workload, registry=registry, invoke=direct if path == "direct" else None)
    return timing, _verify(tools, workload, source, artifacts)


def equivalence(reference, other):
    """Hashes are evidence. Verified stream properties and marker semantics define equivalence."""
    if set(reference) != set(other):
        raise ValueError("The reference and candidate have different output names")
    checks = {}
    for name, expected in reference.items():
        observed = other[name]
        if expected["properties"] != observed["properties"]:
            raise ValueError(f"Different verified media properties for output {name}")
        if [mark["color"] for mark in expected["markers"]] != [mark["color"] for mark in observed["markers"]]:
            raise ValueError(f"Different verified content for output {name}")
        checks[name] = {
            "matching_properties_and_markers": True,
            "same_sha256": expected["sha256"] == observed["sha256"],
        }
    return checks
