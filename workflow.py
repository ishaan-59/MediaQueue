"""In-memory workflow representation and structural DAG validation.

This module deliberately has no dependencies on the API, database, workers, or
media-processing code.  It describes only the task graph; operation-specific
validation belongs to a later semantic-validation layer.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from types import MappingProxyType
from typing import Mapping


class WorkflowValidationError(ValueError):
    """Raised when a workflow is not a structurally valid, non-empty DAG."""


@dataclass(frozen=True, slots=True)
class Task:
    """A logical workflow task and the IDs of its direct prerequisites."""

    task_id: str
    operation: str
    dependencies: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if isinstance(self.dependencies, str):
            raise TypeError("Task dependencies must be an iterable of task IDs, not a string")

        try:
            dependencies = tuple(self.dependencies)
        except TypeError as exc:
            raise TypeError("Task dependencies must be an iterable of task IDs") from exc

        object.__setattr__(self, "dependencies", dependencies)


@dataclass(frozen=True, slots=True, init=False, eq=False, repr=False)
class Workflow:
    """An immutable collection of tasks forming a structurally valid DAG.

    Construction performs all Milestone 1 structural validation.  Query
    methods return task IDs so callers do not need to inspect graph internals.
    Ordering is deterministic for a given task declaration order.
    """

    _tasks: tuple[Task, ...]
    _tasks_by_id: Mapping[str, Task]
    _prerequisites: Mapping[str, tuple[str, ...]]
    _dependents: Mapping[str, tuple[str, ...]]
    _topological_order: tuple[str, ...]
    _root_task_ids: tuple[str, ...]

    def __init__(self, tasks: Iterable[Task]) -> None:
        if hasattr(self, "_tasks"):
            raise AttributeError("A validated workflow cannot be reinitialized")
        task_list = tuple(tasks)
        self._validate_tasks(task_list)

        tasks_by_id = {task.task_id: task for task in task_list}
        prerequisites = {
            task.task_id: task.dependencies
            for task in task_list
        }

        self._validate_references(task_list, tasks_by_id)
        topological_order = self._create_topological_order(prerequisites)

        dependents: dict[str, list[str]] = {
            task.task_id: []
            for task in task_list
        }
        for task in task_list:
            for prerequisite_id in task.dependencies:
                dependents[prerequisite_id].append(task.task_id)

        object.__setattr__(self, "_tasks", task_list)
        object.__setattr__(self, "_tasks_by_id", MappingProxyType(tasks_by_id))
        object.__setattr__(self, "_prerequisites", MappingProxyType(prerequisites))
        object.__setattr__(self, "_dependents", MappingProxyType({
            task_id: tuple(task_dependents) for task_id, task_dependents in dependents.items()
        }))
        object.__setattr__(self, "_topological_order", topological_order)
        object.__setattr__(self, "_root_task_ids", tuple(
            task.task_id for task in task_list if not task.dependencies
        ))

    @staticmethod
    def _validate_tasks(tasks: tuple[Task, ...]) -> None:
        if not tasks:
            raise WorkflowValidationError("A workflow must contain at least one task")

        seen_ids: set[str] = set()

        for task in tasks:
            if not isinstance(task, Task):
                raise WorkflowValidationError(
                    "Every workflow entry must be a Task instance"
                )

            if not isinstance(task.task_id, str) or not task.task_id.strip():
                raise WorkflowValidationError("Task IDs must be non-empty strings")

            if task.task_id in seen_ids:
                raise WorkflowValidationError(
                    f"Duplicate task ID: {task.task_id!r}"
                )
            seen_ids.add(task.task_id)

            if not isinstance(task.operation, str) or not task.operation.strip():
                raise WorkflowValidationError(
                    f"Task {task.task_id!r} must have a non-empty operation identifier"
                )

            seen_dependencies: set[str] = set()
            for dependency_id in task.dependencies:
                if not isinstance(dependency_id, str) or not dependency_id.strip():
                    raise WorkflowValidationError(
                        f"Task {task.task_id!r} has an invalid dependency ID"
                    )
                if dependency_id == task.task_id:
                    raise WorkflowValidationError(
                        f"Task {task.task_id!r} cannot depend on itself"
                    )
                if dependency_id in seen_dependencies:
                    raise WorkflowValidationError(
                        f"Task {task.task_id!r} declares dependency "
                        f"{dependency_id!r} more than once"
                    )
                seen_dependencies.add(dependency_id)

    @staticmethod
    def _validate_references(
        tasks: tuple[Task, ...],
        tasks_by_id: Mapping[str, Task],
    ) -> None:
        for task in tasks:
            for dependency_id in task.dependencies:
                if dependency_id not in tasks_by_id:
                    raise WorkflowValidationError(
                        f"Task {task.task_id!r} depends on unknown task "
                        f"{dependency_id!r}"
                    )

    @staticmethod
    def _create_topological_order(
        prerequisites: Mapping[str, tuple[str, ...]],
    ) -> tuple[str, ...]:
        sorter = TopologicalSorter(prerequisites)

        try:
            return tuple(sorter.static_order())
        except CycleError as exc:
            cycle = exc.args[1] if len(exc.args) > 1 else ()
            cycle_description = " -> ".join(str(task_id) for task_id in cycle)
            detail = f": {cycle_description}" if cycle_description else ""
            raise WorkflowValidationError(
                f"Workflow contains a dependency cycle{detail}"
            ) from exc

    @property
    def tasks(self) -> tuple[Task, ...]:
        """Return tasks in their declaration order."""

        return self._tasks

    @property
    def root_task_ids(self) -> tuple[str, ...]:
        """Return tasks with no prerequisites, in declaration order."""

        return self._root_task_ids

    def topological_order(self) -> tuple[str, ...]:
        """Return one valid ordering in which prerequisites precede dependents."""

        return self._topological_order

    def task(self, task_id: str) -> Task:
        """Return a task definition by ID."""

        self._ensure_known_task(task_id)
        return self._tasks_by_id[task_id]

    def prerequisites(self, task_id: str) -> tuple[str, ...]:
        """Return direct prerequisite IDs in presentation order, with no execution priority."""

        self._ensure_known_task(task_id)
        return self._prerequisites[task_id]

    def dependents(self, task_id: str) -> tuple[str, ...]:
        """Return IDs of tasks that directly depend on the requested task."""

        self._ensure_known_task(task_id)
        return self._dependents[task_id]

    def _ensure_known_task(self, task_id: str) -> None:
        if task_id not in self._tasks_by_id:
            raise KeyError(f"Unknown task ID: {task_id!r}")

    def __len__(self) -> int:
        return len(self._tasks)

    def __iter__(self) -> Iterator[Task]:
        return iter(self._tasks)
