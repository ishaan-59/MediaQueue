from uuid import uuid4

import pytest

from workflow import WorkflowValidationError
from workflow_spec import (
    OperationContract,
    Parameter,
    SemanticValidationError,
    SourceRef,
    TaskOutputRef,
    TaskSpec,
    validate_workflow,
)


def test_union_retains_control_edges_and_deduplicates_data_edges():
    source = uuid4()
    contracts = {
        "split": OperationContract("split", "1", {"source": {"text"}}, {"left": "text", "right": "text"}),
        "merge": OperationContract("merge", "1", {"left": {"text"}, "right": {"text"}}),
        "gate": OperationContract("gate", "1"),
    }
    tasks = [
        TaskSpec("merge", "merge", {
            "left": TaskOutputRef("a", "right"), "right": TaskOutputRef("a", "left"),
        }, control_dependencies=("gate", "a")),
        TaskSpec("a", "split", {"source": SourceRef(source)}),
        TaskSpec("gate", "gate"),
    ]
    graph = validate_workflow(tasks, contracts, {source: "text"})

    assert graph.prerequisites("merge") == ("gate", "a")
    assert graph.dependents("a") == ("merge",)
    assert graph.topological_order()[-1] == "merge"


@pytest.mark.parametrize("case, error", [
    ("unsupported", "unsupported operation"), ("missing-input", "missing.*body"),
    ("extra-input", "unexpected.*extra"), ("missing-param", "missing.*repeat"),
    ("extra-param", "unexpected.*other"), ("invalid-param", "invalid parameter"),
    ("bool-is-not-int", "invalid parameter"), ("unknown-source", "unknown source"),
    ("wrong-type", "cannot accept artifact type"), ("bad-output", "unknown output"),
])
def test_semantic_errors(case, error):
    source = uuid4()
    inputs = {"body": SourceRef(source)}
    params = {"repeat": 2}
    source_types = {source: "text"}
    op = "repeat"
    if case == "unsupported":
        op = "no-handler"
    elif case == "missing-input":
        inputs = {}
    elif case == "extra-input":
        inputs["extra"] = SourceRef(source)
    elif case == "missing-param":
        params = {}
    elif case == "extra-param":
        params["other"] = "extra"
    elif case == "invalid-param":
        params["repeat"] = 11
    elif case == "bool-is-not-int":
        params["repeat"] = True
    elif case == "unknown-source":
        source_types = {}
    elif case == "wrong-type":
        source_types[source] = "video"
    elif case == "bad-output":
        inputs["body"] = TaskOutputRef("producer", "missing")

    contracts = {
        "repeat": OperationContract(
            "repeat", "1", {"body": {"text"}}, {"result": "text"},
            {"repeat": Parameter("integer", minimum=1, maximum=10)},
        ),
        "produce": OperationContract("produce", "1", outputs={"body": "text"}),
    }
    with pytest.raises(SemanticValidationError, match=error):
        validate_workflow([TaskSpec("repeat", op, inputs, params), TaskSpec("producer", "produce")],
                          contracts, source_types)


@pytest.mark.parametrize("tasks, error", [
    ([TaskSpec("a", "op", {"body": TaskOutputRef("b", "out")}),
      TaskSpec("b", "op", {"body": TaskOutputRef("a", "out")})], "dependency cycle"),
    ([TaskSpec("a", "op", {"body": TaskOutputRef("a", "out")})], "cannot depend on itself"),
    ([TaskSpec("a", "op", {"body": TaskOutputRef("missing", "out")})], "depends on unknown task"),
    ([TaskSpec("a", "op"), TaskSpec("b", "op", control_dependencies=("a", "a"))], "more than once"),
])
def test_effective_graph_reuses_structural_validation(tasks, error):
    contract = OperationContract("op", "1", {"body": {"text"}}, {"out": "text"})
    with pytest.raises(WorkflowValidationError, match=error):
        validate_workflow(tasks, {"op": contract}, {})


@pytest.mark.parametrize("value", [float("nan"), float("inf"), 2**63, b"bytes", {1: "value"}, "a\x00b", "\ud800"])
def test_rejects_values_that_cannot_round_trip_as_parameters(value):
    with pytest.raises(SemanticValidationError):
        TaskSpec("task", "operation", parameters={"value": [value]})


def test_rejects_cyclic_parameter_objects():
    value = []
    value.append(value)
    with pytest.raises(SemanticValidationError, match="cycle"):
        TaskSpec("task", "operation", parameters={"value": value})


def test_parameters_are_deeply_immutable_with_detached_json_copies():
    raw = {"value": {"items": [True, 3, "text"]}}
    task = TaskSpec("task", "operation", parameters=raw)
    raw["value"]["items"].append("edit")
    detached = task.parameter_data()
    detached["value"]["items"].append("another edit")

    assert task.parameter_data() == {"value": {"items": [True, 3, "text"]}}
    with pytest.raises(TypeError):
        task.parameters["value"]["items"] = ()


def test_contract_fingerprint_pins_parameters_types_and_revision():
    def operation(*, revision="1", maximum=5, input_types=("audio", "text")):
        return OperationContract(
            "op", revision, {"body": input_types}, {"output": "text"},
            {"limit": Parameter("integer", required=False, maximum=maximum)},
        )

    original = operation()
    assert original.fingerprint == operation(input_types=("text", "audio")).fingerprint
    assert original.fingerprint != operation(input_types=("audio",)).fingerprint
    assert original.fingerprint != operation(maximum=6).fingerprint
    assert original.fingerprint != operation(revision="2").fingerprint
