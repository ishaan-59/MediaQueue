import pytest

from workflow import Task, Workflow, WorkflowValidationError


def assert_valid_topological_order(workflow: Workflow) -> None:
    order = workflow.topological_order()
    positions = {task_id: index for index, task_id in enumerate(order)}

    assert len(order) == len(workflow)
    assert set(order) == {task.task_id for task in workflow}

    for task in workflow:
        for prerequisite_id in workflow.prerequisites(task.task_id):
            assert positions[prerequisite_id] < positions[task.task_id]


def test_single_task_workflow() -> None:
    task = Task("thumbnail", "generate_thumbnail")
    workflow = Workflow([task])

    assert workflow.tasks == (task,)
    assert workflow.root_task_ids == ("thumbnail",)
    assert workflow.topological_order() == ("thumbnail",)
    assert workflow.prerequisites("thumbnail") == ()
    assert workflow.dependents("thumbnail") == ()
    assert workflow.task("thumbnail") is task


def test_linear_workflow() -> None:
    workflow = Workflow(
        [
            Task("thumbnail", "generate_thumbnail", ("compress",)),
            Task("compress", "compress", ("upload",)),
            Task("upload", "read_upload"),
        ]
    )

    assert workflow.root_task_ids == ("upload",)
    assert workflow.topological_order() == ("upload", "compress", "thumbnail")
    assert workflow.prerequisites("compress") == ("upload",)
    assert workflow.dependents("compress") == ("thumbnail",)


def test_parallel_branches() -> None:
    workflow = Workflow(
        [
            Task("source", "read_upload"),
            Task("audio", "extract_audio", ("source",)),
            Task("thumbnail", "generate_thumbnail", ("source",)),
        ]
    )

    assert workflow.root_task_ids == ("source",)
    assert workflow.dependents("source") == ("audio", "thumbnail")
    assert_valid_topological_order(workflow)


def test_diamond_workflow() -> None:
    workflow = Workflow(
        [
            Task("source", "read_upload"),
            Task("video", "compress", ("source",)),
            Task("audio", "extract_audio", ("source",)),
            Task("package", "package", ("video", "audio")),
        ]
    )

    assert workflow.dependents("source") == ("video", "audio")
    assert workflow.prerequisites("package") == ("video", "audio")
    assert_valid_topological_order(workflow)


def test_disconnected_components() -> None:
    workflow = Workflow(
        [
            Task("first_root", "first"),
            Task("first_child", "second", ("first_root",)),
            Task("second_root", "third"),
            Task("second_child", "fourth", ("second_root",)),
        ]
    )

    assert workflow.root_task_ids == ("first_root", "second_root")
    assert_valid_topological_order(workflow)


def test_cycle_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="dependency cycle"):
        Workflow(
            [
                Task("first", "first", ("second",)),
                Task("second", "second", ("third",)),
                Task("third", "third", ("first",)),
            ]
        )


def test_cycle_in_disconnected_component_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="dependency cycle"):
        Workflow([Task("independent", "work"), Task("a", "work", ("b",)), Task("b", "work", ("a",))])


@pytest.mark.parametrize("task", [1, Task(43, "work"), Task("task", None), Task("task", "work", (False,))])
def test_invalid_task_and_dependency_types(task) -> None:
    with pytest.raises(WorkflowValidationError):
        Workflow([task])


def test_validated_workflow_rejects_reassignment_reinitialization_and_mapping_edits() -> None:
    workflow = Workflow([Task("a", "work"), Task("b", "work", ("a",))])
    with pytest.raises(AttributeError):
        workflow._tasks = ()
    with pytest.raises(AttributeError):
        workflow.__init__([Task("substitute", "work")])
    with pytest.raises(TypeError):
        workflow._prerequisites["b"] = ()
    assert workflow.prerequisites("b") == ("a",)


def test_self_dependency_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="cannot depend on itself"):
        Workflow([Task("thumbnail", "generate_thumbnail", ("thumbnail",))])


def test_duplicate_task_ids_are_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="Duplicate task ID"):
        Workflow(
            [
                Task("duplicate", "first"),
                Task("duplicate", "second"),
            ]
        )


def test_missing_task_reference_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="depends on unknown task"):
        Workflow([Task("thumbnail", "generate_thumbnail", ("missing",))])


def test_duplicate_dependency_declarations_are_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="more than once"):
        Workflow(
            [
                Task("source", "read_upload"),
                Task("thumbnail", "generate_thumbnail", ("source", "source")),
            ]
        )


def test_empty_workflow_is_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="at least one task"):
        Workflow([])


@pytest.mark.parametrize(
    ("task", "message"),
    [
        (Task("", "operation"), "Task IDs"),
        (Task("task", ""), "operation identifier"),
        (Task("task", "operation", ("",)), "invalid dependency ID"),
    ],
)
def test_blank_identifiers_are_rejected(task: Task, message: str) -> None:
    with pytest.raises(WorkflowValidationError, match=message):
        Workflow([task])


def test_dependencies_are_copied_to_an_immutable_tuple() -> None:
    dependency_ids = ["source"]
    task = Task("thumbnail", "generate_thumbnail", dependency_ids)
    dependency_ids.append("later_change")

    workflow = Workflow([Task("source", "read_upload"), task])

    assert task.dependencies == ("source",)
    assert workflow.prerequisites("thumbnail") == ("source",)


def test_unknown_task_queries_raise_key_error() -> None:
    workflow = Workflow([Task("known", "operation")])

    with pytest.raises(KeyError, match="Unknown task ID"):
        workflow.dependents("unknown")
