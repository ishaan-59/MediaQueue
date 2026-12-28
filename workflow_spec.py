"""Artifact-aware definitions and semantic validation, independent of execution."""

import hashlib
import json
import math
import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from uuid import UUID

from telemetry import span
from workflow import Task, Workflow


class SemanticValidationError(ValueError):
    """An artifact workflow or operation contract has invalid semantics."""


class UnsupportedOperationError(SemanticValidationError):
    """A task's operation is absent from the submission catalog."""


_SLOT = re.compile(r"[a-z][a-z0-9_-]{0,63}")
_LABEL = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.+/\-]{0,95}")


def validate_slot(name: str) -> None:
    if not isinstance(name, str) or not _SLOT.fullmatch(name):
        raise SemanticValidationError(f"Invalid slot name: {name!r}")


def validate_label(value: str) -> None:
    if not isinstance(value, str) or not _LABEL.fullmatch(value):
        raise SemanticValidationError(f"Invalid operation, revision or artifact type: {value!r}")


def _utf8(value: str) -> bytes:
    if "\x00" in value:
        raise SemanticValidationError("Text values cannot contain NUL characters")
    try:
        return value.encode("utf-8")
    except UnicodeError as exc:
        raise SemanticValidationError("Text values must be valid UTF-8") from exc


def validate_task_id(task_id: str) -> None:
    if not isinstance(task_id, str) or not task_id.strip() or len(_utf8(task_id)) > 256:
        raise SemanticValidationError("Task IDs must be nonblank and at most 256 UTF-8 bytes")


def _freeze_json(value: object, depth: int = 0) -> object:
    if depth > 64:
        raise SemanticValidationError("Parameters contain a cycle or exceed 64 levels of nesting")
    if value is None or type(value) is bool:
        return value
    if type(value) is str:
        _utf8(value)
        return value
    if type(value) is int and -(2**63) <= value < 2**63:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    if isinstance(value, Mapping):
        items = {}
        for key, item in value.items():
            if type(key) is not str:
                raise SemanticValidationError("Parameter object keys must be strings")
            _utf8(key)
            items[key] = _freeze_json(item, depth + 1)
        return MappingProxyType(items)
    if type(value) in (list, tuple):
        return tuple(_freeze_json(item, depth + 1) for item in value)
    raise SemanticValidationError("Parameters must be JSON values with finite numbers and 64-bit integers")


def _json_data(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _json_data(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_json_data(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class SourceRef:
    artifact_id: UUID

    def __post_init__(self) -> None:
        if not isinstance(self.artifact_id, UUID):
            raise SemanticValidationError("Source references must use a registered artifact UUID")


@dataclass(frozen=True, slots=True)
class TaskOutputRef:
    """A named output of a task in the workflow being submitted."""

    task_id: str
    output_name: str

    def __post_init__(self) -> None:
        validate_task_id(self.task_id)
        validate_slot(self.output_name)


@dataclass(frozen=True, slots=True)
class TaskSpec:
    task_id: str
    operation: str
    inputs: Mapping[str, SourceRef | TaskOutputRef] = field(default_factory=dict)
    parameters: Mapping[str, object] = field(default_factory=dict)
    control_dependencies: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        validate_task_id(self.task_id)
        validate_label(self.operation)
        if not isinstance(self.inputs, Mapping) or not isinstance(self.parameters, Mapping):
            raise SemanticValidationError("Inputs and parameters must be named mappings")
        bindings = dict(self.inputs)
        for name, reference in bindings.items():
            validate_slot(name)
            if not isinstance(reference, (SourceRef, TaskOutputRef)):
                raise SemanticValidationError(f"Input {name!r} must reference a source or task output")
        object.__setattr__(self, "inputs", MappingProxyType(bindings))
        object.__setattr__(self, "parameters", _freeze_json(self.parameters))
        if isinstance(self.control_dependencies, str):
            raise SemanticValidationError("Control dependencies must be a sequence of task IDs")
        try:
            dependencies = tuple(self.control_dependencies)
        except TypeError as exc:
            raise SemanticValidationError("Control dependencies must be a sequence of task IDs") from exc
        for dependency in dependencies:
            validate_task_id(dependency)
        object.__setattr__(self, "control_dependencies", dependencies)

    def parameter_data(self) -> dict[str, object]:
        """Return a detached JSON-ready copy of the immutable parameters."""
        return {name: _json_data(value) for name, value in self.parameters.items()}


_PARAMETER_TYPES = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "object": (MappingProxyType,),
    "array": (tuple,),
}


@dataclass(frozen=True, slots=True)
class Parameter:
    kind: str
    required: bool = True
    minimum: int | float | None = None
    maximum: int | float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.kind, str) or self.kind not in _PARAMETER_TYPES or type(self.required) is not bool:
            raise SemanticValidationError("Invalid parameter type or required flag")
        for limit in (self.minimum, self.maximum):
            if limit is not None:
                _freeze_json(limit)
                if self.kind not in ("integer", "number") or type(limit) not in _PARAMETER_TYPES[self.kind]:
                    raise SemanticValidationError("Numeric bounds must match the parameter type")
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise SemanticValidationError("Parameter minimum exceeds its maximum")

    def accepts(self, value: object) -> bool:
        return (
            type(value) in _PARAMETER_TYPES[self.kind]
            and (self.minimum is None or value >= self.minimum)
            and (self.maximum is None or value <= self.maximum)
        )


@dataclass(frozen=True, slots=True)
class OperationContract:
    operation: str
    revision: str
    inputs: Mapping[str, Collection[str]] = field(default_factory=dict)
    outputs: Mapping[str, str] = field(default_factory=dict)
    parameters: Mapping[str, Parameter] = field(default_factory=dict)
    parameter_order: tuple[tuple[str, str], ...] = ()
    fingerprint: str = field(init=False)

    def __post_init__(self) -> None:
        validate_label(self.operation)
        validate_label(self.revision)
        if not all(isinstance(values, Mapping) for values in (self.inputs, self.outputs, self.parameters)):
            raise SemanticValidationError("Contract inputs, outputs, and parameters must be named mappings")
        inputs = {}
        for name, types in self.inputs.items():
            validate_slot(name)
            if isinstance(types, (str, bytes, Mapping)) or not isinstance(types, Collection) or not types:
                raise SemanticValidationError(f"Input {name!r} must declare accepted artifact types")
            for artifact_type in types:
                validate_label(artifact_type)
            inputs[name] = frozenset(types)
        outputs = dict(self.outputs)
        for name, artifact_type in outputs.items():
            validate_slot(name)
            validate_label(artifact_type)
        parameters = dict(self.parameters)
        for name, rule in parameters.items():
            validate_slot(name)
            if not isinstance(rule, Parameter):
                raise SemanticValidationError(f"Parameter {name!r} must declare a validation rule")

        order = set()
        for pair in self.parameter_order:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise SemanticValidationError("Parameter ordering requires a pair of parameter names")
            smaller, larger = pair
            validate_slot(smaller)
            validate_slot(larger)
            if smaller == larger or any(
                name not in parameters or not parameters[name].required
                or parameters[name].kind not in ("integer", "number")
                for name in pair
            ):
                raise SemanticValidationError("Parameter ordering requires two distinct, required numeric parameters")
            order.add((smaller, larger))
        parameter_order = tuple(sorted(order))
        object.__setattr__(self, "inputs", MappingProxyType(inputs))
        object.__setattr__(self, "outputs", MappingProxyType(outputs))
        object.__setattr__(self, "parameters", MappingProxyType(parameters))
        object.__setattr__(self, "parameter_order", parameter_order)
        definition = {
            "operation": self.operation, "revision": self.revision,
            "inputs": {name: sorted(types) for name, types in inputs.items()},
            "outputs": outputs,
            "parameters": {
                name: [rule.kind, rule.required, rule.minimum, rule.maximum]
                for name, rule in parameters.items()
            },
        }
        if parameter_order:
            definition["parameter_order"] = parameter_order
        canonical = json.dumps(definition, sort_keys=True, separators=(",", ":"), allow_nan=False)
        object.__setattr__(self, "fingerprint", hashlib.sha256(canonical.encode("utf-8")).hexdigest())

    def validate_parameters(self, spec: TaskSpec) -> None:
        required = {name for name, rule in self.parameters.items() if rule.required}
        missing = required - spec.parameters.keys()
        extra = spec.parameters.keys() - self.parameters.keys()
        if missing or extra:
            raise SemanticValidationError(
                f"Task {spec.task_id!r} parameters: missing {sorted(missing)}, unexpected {sorted(extra)}"
            )
        for name, value in spec.parameters.items():
            if not self.parameters[name].accepts(value):
                raise SemanticValidationError(f"Task {spec.task_id!r} has invalid parameter {name!r}")
        for smaller, larger in self.parameter_order:
            if spec.parameters[smaller] >= spec.parameters[larger]:
                raise SemanticValidationError(f"Task {spec.task_id!r} requires {smaller} < {larger}")


def validate_workflow(
    tasks: Iterable[TaskSpec],
    contracts: Mapping[str, OperationContract],
    source_types: Mapping[UUID, str],
) -> Workflow:
    """Validate inputs and parameters and return the effective structural DAG."""
    specs = tuple(tasks)
    # Validate explicit declarations before deduplication, then validate the union.
    with span("validation.structure", task_count=len(specs)) as timing:
        Workflow(Task(spec.task_id, spec.operation, spec.control_dependencies) for spec in specs)
        graph = Workflow(
            Task(spec.task_id, spec.operation, tuple(dict.fromkeys((
                *spec.control_dependencies,
                *(ref.task_id for ref in spec.inputs.values() if isinstance(ref, TaskOutputRef)),
            ))))
            for spec in specs
        )
        if timing.enabled:
            timing.set(edge_count=sum(len(task.dependencies) for task in graph.tasks))
    with span("validation.semantics", task_count=len(specs)):
        _validate_artifact_semantics(specs, contracts, source_types)
    return graph


def _validate_artifact_semantics(specs, contracts, source_types):
    by_task = {}
    for spec in specs:
        contract = contracts.get(spec.operation)
        if contract is None or contract.operation != spec.operation:
            raise UnsupportedOperationError(f"Task {spec.task_id!r} has unsupported operation {spec.operation!r}")
        by_task[spec.task_id] = contract

    for spec in specs:
        contract = by_task[spec.task_id]
        missing = set(contract.inputs) - spec.inputs.keys()
        extra = spec.inputs.keys() - contract.inputs.keys()
        if missing or extra:
            raise SemanticValidationError(
                f"Task {spec.task_id!r} input slots: missing {sorted(missing)}, unexpected {sorted(extra)}"
            )
        with span("validation.contract", detail=True, task_id=spec.task_id, operation=contract.operation,
                  contract_revision=contract.revision, contract_fingerprint=contract.fingerprint):
            contract.validate_parameters(spec)
        for name, reference in spec.inputs.items():
            if isinstance(reference, SourceRef):
                artifact_type = source_types.get(reference.artifact_id)
                if artifact_type is None:
                    raise SemanticValidationError(f"Task {spec.task_id!r} references unknown source {reference.artifact_id}")
            else:
                artifact_type = by_task[reference.task_id].outputs.get(reference.output_name)
                if artifact_type is None:
                    raise SemanticValidationError(
                        f"Task {spec.task_id!r} references unknown output {reference.task_id!r}/{reference.output_name!r}"
                    )
            if artifact_type not in contract.inputs[name]:
                raise SemanticValidationError(
                    f"Task {spec.task_id!r} input {name!r} cannot accept artifact type {artifact_type!r}"
                )
