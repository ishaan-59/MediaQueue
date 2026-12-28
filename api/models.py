"""Request and response schemas for the local service."""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from telemetry import span
from workflow_engine import WorkflowStatus
from workflow_spec import SourceRef, TaskOutputRef, TaskSpec


TaskID = Annotated[str, Field(min_length=1, max_length=256)]
Slot = Annotated[str, Field(min_length=1, max_length=64)]
TaskState = Literal["blocked", "queued", "running", "succeeded", "failed", "skipped"]


class StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceInput(StrictRequest):
    kind: Literal["source"]
    artifact_id: UUID

    def to_ref(self) -> SourceRef:
        return SourceRef(self.artifact_id)


class TaskOutputInput(StrictRequest):
    kind: Literal["task_output"]
    task_id: TaskID
    output_name: Slot

    def to_ref(self) -> TaskOutputRef:
        return TaskOutputRef(self.task_id, self.output_name)


ArtifactInput = Annotated[SourceInput | TaskOutputInput, Field(discriminator="kind")]


class TaskSubmission(StrictRequest):
    task_id: TaskID
    operation: Annotated[str, Field(min_length=1, max_length=96)]
    inputs: dict[Slot, ArtifactInput] = Field(default_factory=dict)
    parameters: dict[str, Any] = Field(default_factory=dict)
    control_dependencies: list[TaskID] = Field(default_factory=list)

    def to_spec(self) -> TaskSpec:
        return TaskSpec(
            self.task_id, self.operation, {name: ref.to_ref() for name, ref in self.inputs.items()},
            self.parameters, tuple(self.control_dependencies),
        )


class WorkflowSubmission(StrictRequest):
    tasks: Annotated[list[TaskSubmission], Field(min_length=1)]

    @model_validator(mode="wrap")
    @classmethod
    def observe_representation(cls, value, handler):
        with span("api.workflow_representation"):
            return handler(value)


class RequestIssue(BaseModel):
    location: list[str]
    type: str


class ErrorResponse(BaseModel):
    code: str
    detail: str
    issues: list[RequestIssue] | None = None


class AcceptedWorkflow(BaseModel):
    workflow_id: UUID
    status: Literal["pending"] = "pending"
    created_at: datetime
    status_url: str


class SourceMetadata(BaseModel):
    artifact_id: UUID
    artifact_type: str
    size_bytes: int
    registered_at: datetime


class ParameterMetadata(BaseModel):
    type: str
    required: bool
    minimum: int | float | None
    maximum: int | float | None
    has_default: bool
    default: int | float | bool | None


class ParameterOrder(BaseModel):
    smaller: str
    larger: str


class OperationMetadata(BaseModel):
    operation: str
    revision: str
    fingerprint: str
    description: str
    inputs: dict[str, list[str]]
    outputs: dict[str, str]
    parameters: dict[str, ParameterMetadata]
    parameter_order: list[ParameterOrder]
    limitations: list[str]


class OperationCatalog(BaseModel):
    operations: list[OperationMetadata]
    live_worker_availability: Literal["unknown"] = "unknown"


class TaskOutput(BaseModel):
    output_name: str
    artifact_type: str
    artifact_id: UUID | None


class TaskSummary(BaseModel):
    task_id: str
    operation: str
    status: TaskState
    dependencies: list[str]
    control_dependencies: list[str]
    attempt_count: int
    max_attempts: int
    outputs: list[TaskOutput]


class TaskDetail(TaskSummary):
    contract_revision: str | None
    contract_fingerprint: str | None
    parameters: dict[str, Any]


class WorkflowProgress(BaseModel):
    total: int
    blocked: int
    queued: int
    running: int
    succeeded: int
    failed: int
    skipped: int


class WorkflowSummary(BaseModel):
    workflow_id: UUID
    created_at: datetime
    status: WorkflowStatus
    tasks: list[TaskSummary]
    progress: WorkflowProgress


class Attempt(BaseModel):
    attempt_id: UUID
    attempt_number: int
    task_id: str
    worker_id: str
    status: Literal["running", "succeeded", "failed", "expired"]
    started_at: datetime
    heartbeat_at: datetime
    finished_at: datetime | None
    lease_expires_at: datetime
    failure_kind: Literal["transient", "permanent", "unsupported", "unexpected", "lease_expired"] | None
    error: str | None


class ArtifactMetadata(BaseModel):
    artifact_id: UUID
    artifact_type: str
    workflow_id: UUID
    task_id: str
    attempt_id: UUID
    output_name: str
    size_bytes: int
    published_at: datetime
    content_url: str


class JobRequest(BaseModel):
    upload_id: UUID
    operation: Literal["thumbnail", "compress", "transcribe"] = "thumbnail"


class JobAccepted(BaseModel):
    job_id: UUID
    operation: str
    status: Literal["queued", "running", "succeeded"]


class JobStatus(BaseModel):
    job_id: UUID
    upload_id: UUID
    operation: str
    status: Literal["queued", "running", "succeeded", "failed"]
    created_at: datetime
    error: str | None


class LegacyUpload(BaseModel):
    upload_id: str
    filename: str | None
    content_type: str | None


class LegacyThumbnail(BaseModel):
    upload_id: str
    thumbnail_filename: str
