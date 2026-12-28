"""Artifact registration, explicit input resolution, and the publication ledger."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, BinaryIO, Literal
from uuid import UUID, uuid4

import psycopg

from artifact_storage import (
    ArtifactError, ArtifactStorage, MissingArtifactError, PreparedOutputs, StorageConfigurationError,
    published_key, source_key,
)
from telemetry import span, transaction
from workflow_spec import OperationContract, SemanticValidationError, TaskSpec, validate_label, validate_slot

if TYPE_CHECKING:
    from workflow_engine import ClaimedTask


@dataclass(frozen=True, slots=True)
class Artifact:
    artifact_id: UUID
    artifact_type: str
    storage_key: str
    size_bytes: int
    path: Path


@dataclass(frozen=True, slots=True)
class ArtifactContext:
    task: ClaimedTask
    parameters: Mapping[str, object]
    inputs: Mapping[str, Artifact]
    staging_dir: Path
    outputs: Mapping[str, str]

    def output_path(self, name: str) -> Path:
        if name not in self.outputs:
            raise ArtifactError(f"Unknown output name: {name!r}")
        return self.staging_dir / name


@dataclass(frozen=True, slots=True)
class ArtifactOperation:
    contract: OperationContract
    handler: Callable[[ArtifactContext], Iterable[str]]


def require_artifact_storage(conn: psycopg.Connection, storage: ArtifactStorage) -> UUID:
    binding = conn.execute("SELECT namespace_id, root_path FROM artifact_storage_config").fetchone()
    if binding is None or binding[1] is None:
        raise StorageConfigurationError("Bind the artifact storage root to this catalog before use")
    namespace_id, root_path = binding
    if root_path != str(storage.root) or storage.read_namespace() != namespace_id:
        raise StorageConfigurationError("Artifact storage root or namespace does not match this catalog")
    return namespace_id


def bind_artifact_storage(database_url: str, storage: ArtifactStorage) -> UUID:
    """Bind a trusted local root offline, verifying any existing authoritative files first."""
    with psycopg.connect(database_url) as conn:
        binding = conn.execute(
            "SELECT namespace_id, root_path FROM artifact_storage_config FOR UPDATE"
        ).fetchone()
        if binding is None:
            raise StorageConfigurationError("The artifact catalog has no storage identity")
        namespace_id, root_path = binding
        if root_path is not None:
            return require_artifact_storage(conn, storage)
        if storage.read_namespace() not in (None, namespace_id):
            raise StorageConfigurationError("Artifact storage root belongs to a different catalog")
        files = conn.execute(
            """
            SELECT storage_key, size_bytes FROM source_artifacts
            UNION ALL SELECT storage_key, size_bytes FROM workflow_published_artifacts
            """
        ).fetchall()
        for key, size in files:
            storage.resolve(key, size)
        storage.install_namespace(namespace_id)
        conn.execute("UPDATE artifact_storage_config SET root_path = %s", (str(storage.root),))
    return namespace_id


def register_source_artifact(
    database_url: str, storage: ArtifactStorage, stream: BinaryIO, artifact_type: str,
) -> UUID:
    """Make an immutable managed copy of caller-opened data and register its declared type."""
    validate_label(artifact_type)
    with psycopg.connect(database_url) as conn:
        require_artifact_storage(conn, storage)
    artifact_id = uuid4()
    size = _copy_registered_source(storage, stream, artifact_id)
    with span("source.registration", artifact_id=artifact_id) as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(database_url)
        with transaction(connection, timing) as conn:
            _insert_source(conn, artifact_id, artifact_type, size)
    return artifact_id


def _copy_registered_source(storage, stream, artifact_id):
    with span("source.copy", artifact_id=artifact_id) as timing:
        size = storage.copy_source(stream, artifact_id)
        timing.set(bytes=size)
        return size


def _insert_source(conn: psycopg.Connection, artifact_id: UUID, artifact_type: str, size: int) -> None:
    conn.execute(
        "INSERT INTO source_artifacts (artifact_id, artifact_type, storage_key, size_bytes) VALUES (%s, %s, %s, %s)",
        (artifact_id, artifact_type, source_key(artifact_id), size),
    )


def register_source_in_transaction(
    conn: psycopg.Connection, storage: ArtifactStorage, stream: BinaryIO, artifact_type: str,
) -> UUID:
    """Register bytes and allow the caller to commit an alias with the source row."""
    validate_label(artifact_type)
    require_artifact_storage(conn, storage)
    artifact_id = uuid4()
    size = _copy_registered_source(storage, stream, artifact_id)
    _insert_source(conn, artifact_id, artifact_type, size)
    return artifact_id


# A metadata row is consumable only once the scoped attempt and task have succeeded.
OFFICIAL_ARTIFACTS_SQL = """
    SELECT published.*, expected.artifact_type
    FROM workflow_published_artifacts AS published
    JOIN workflow_output_specs AS expected USING (workflow_id, task_id, output_name)
    JOIN workflow_task_attempts AS attempt USING (workflow_id, task_id, attempt_id)
    JOIN workflow_tasks AS task USING (workflow_id, task_id)
    WHERE attempt.status = 'succeeded' AND task.status = 'succeeded'
"""


def _resolved(storage: ArtifactStorage, row: tuple) -> Artifact:
    artifact_id, artifact_type, key, size = row
    with span("artifact.resolve", artifact_id=artifact_id, bytes=size):
        return Artifact(artifact_id, artifact_type, key, size, storage.resolve(key, size))


def get_published_artifact(
    database_url: str, storage: ArtifactStorage, workflow_id: UUID, task_id: str, output_name: str,
) -> Artifact | None:
    """Resolve one official output without consulting staging or other attempts."""
    validate_slot(output_name)
    with psycopg.connect(database_url) as conn:
        require_artifact_storage(conn, storage)
        row = conn.execute(
            f"""
            WITH official AS ({OFFICIAL_ARTIFACTS_SQL})
            SELECT artifact_id, artifact_type, storage_key, size_bytes FROM official
            WHERE workflow_id = %s AND task_id = %s AND output_name = %s
            """,
            (workflow_id, task_id, output_name),
        ).fetchone()
    return _resolved(storage, row) if row is not None else None


def build_artifact_context(
    database_url: str, storage: ArtifactStorage, task: ClaimedTask, contract: OperationContract,
) -> ArtifactContext:
    """Resolve the pinned definition and open a fresh staging area for the handler."""
    task_key = (task.workflow_id, task.task_id)
    with psycopg.connect(database_url) as conn:
        require_artifact_storage(conn, storage)
        definition = conn.execute(
            """
            SELECT def.parameters, def.contract_revision, def.contract_fingerprint, COALESCE((
                SELECT jsonb_object_agg(output_name, artifact_type) FROM workflow_output_specs
                WHERE workflow_id = def.workflow_id AND task_id = def.task_id
            ), '{}'::jsonb)
            FROM workflow_artifact_tasks AS def WHERE def.workflow_id = %s AND def.task_id = %s
            """,
            task_key,
        ).fetchone()
        with span("attempt.verify_pinned_contract"):
            if definition is None or contract.operation != task.operation or definition[1:3] != (
                contract.revision, contract.fingerprint,
            ):
                raise ArtifactError("Worker contract does not match the saved operation contract")
            if definition[3] != contract.outputs:
                raise ArtifactError("Saved outputs do not match the operation contract")

        bindings = conn.execute(
            f"""
            WITH official AS ({OFFICIAL_ARTIFACTS_SQL})
            SELECT binding.input_name, COALESCE(source.artifact_id, output.artifact_id),
                COALESCE(source.artifact_type, output.artifact_type),
                COALESCE(source.storage_key, output.storage_key),
                COALESCE(source.size_bytes, output.size_bytes)
            FROM workflow_input_bindings AS binding
            LEFT JOIN source_artifacts AS source ON source.artifact_id = binding.source_artifact_id
            LEFT JOIN official AS output ON output.workflow_id = binding.workflow_id
                AND output.task_id = binding.upstream_task_id AND output.output_name = binding.upstream_output_name
            WHERE binding.workflow_id = %s AND binding.task_id = %s
            """,
            task_key,
        ).fetchall()

    if {row[0] for row in bindings} != set(contract.inputs):
        raise ArtifactError("Saved bindings do not match the operation's input slots")
    inputs = {}
    for name, *row in bindings:
        if row[0] is None:
            raise ArtifactError(f"Input {name!r} has no registered or officially published artifact")
        if row[1] not in contract.inputs[name]:
            raise ArtifactError(f"Input {name!r} has an incompatible artifact type")
        inputs[name] = _resolved(storage, row)
    with span("attempt.verify_contract"):
        try:
            spec = TaskSpec(task.task_id, task.operation, parameters=definition[0])
            contract.validate_parameters(spec)
        except SemanticValidationError as exc:
            raise ArtifactError("Saved parameters do not match the operation contract") from exc
    with span("attempt.staging"):
        staging = storage.create_staging(task.workflow_id, task.attempt_id)
    return ArtifactContext(
        task,
        spec.parameters,
        MappingProxyType(inputs),
        staging,
        contract.outputs,
    )


def _insert_prepared_outputs(conn: psycopg.Connection, result: PreparedOutputs) -> tuple[tuple[UUID, str, int], ...]:
    """Insert metadata inside the engine's already-authorized completion transaction."""
    definition = conn.execute(
        """
        SELECT ARRAY(SELECT output_name FROM workflow_output_specs
                     WHERE workflow_id = def.workflow_id AND task_id = def.task_id)
        FROM workflow_artifact_tasks AS def WHERE workflow_id = %s AND task_id = %s
        """,
        (result.workflow_id, result.task_id),
    ).fetchone()
    names = {output.name for output in result.files}
    if definition is None or len(names) != len(result.files) or names != set(definition[0]):
        raise ArtifactError("Prepared outputs do not match the saved task definition")
    published = tuple((uuid4(), output.name, output.size_bytes) for output in result.files)
    with conn.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO workflow_published_artifacts (
                artifact_id, workflow_id, task_id, attempt_id, output_name, storage_key, size_bytes
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                (
                    artifact_id, result.workflow_id, result.task_id, result.attempt_id, name,
                    published_key(result.workflow_id, result.attempt_id, name), size,
                )
                for artifact_id, name, size in published
            ),
        )
    return published


@dataclass(frozen=True, slots=True)
class OrphanCandidate:
    workflow_id: UUID
    attempt_id: UUID
    attempt_status: str
    area: Literal["staging", "published"]
    path: Path


def _orphan_rows(conn: psycopg.Connection) -> list[tuple]:
    return conn.execute(
        """
        SELECT attempt.workflow_id, attempt.attempt_id, attempt.status, EXISTS (
            SELECT 1 FROM workflow_published_artifacts AS published WHERE published.attempt_id = attempt.attempt_id
        )
        FROM workflow_task_attempts AS attempt JOIN workflows AS workflow USING (workflow_id)
        WHERE workflow.artifact_aware AND attempt.status IN ('succeeded', 'failed', 'expired')
        ORDER BY attempt.workflow_id, attempt.attempt_id
        """
    ).fetchall()


def _orphan_directories(storage: ArtifactStorage, rows: Iterable[tuple]) -> tuple[OrphanCandidate, ...]:
    candidates = []
    for workflow_id, attempt_id, status, has_publication in rows:
        for area in ("staging",) if has_publication else ("staging", "published"):
            path = storage.existing_attempt_directory(area, workflow_id, attempt_id)
            if path is not None:
                candidates.append(OrphanCandidate(workflow_id, attempt_id, status, area, path))
    return tuple(candidates)


def report_orphans(database_url: str, storage: ArtifactStorage) -> tuple[OrphanCandidate, ...]:
    """Report terminal attempt directories eligible for inspection during offline cleanup."""
    with psycopg.connect(database_url) as conn:
        require_artifact_storage(conn, storage)
        rows = _orphan_rows(conn)
    return _orphan_directories(storage, rows)


@dataclass(frozen=True, slots=True)
class FileFinding:
    storage_key: str
    status: Literal["registered", "published", "unregistered", "partial", "missing", "inconsistent"]
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class StorageReport:
    sources: tuple[FileFinding, ...]
    published: tuple[FileFinding, ...]
    attempt_orphans: tuple[OrphanCandidate, ...]


def _check_files(
    storage: ArtifactStorage, rows: Iterable[tuple[str, int]], present: Literal["registered", "published"],
) -> list[FileFinding]:
    findings = []
    for key, size in rows:
        try:
            storage.resolve(key, size)
        except MissingArtifactError as exc:
            findings.append(FileFinding(key, "missing", str(exc)))
        except ArtifactError as exc:
            findings.append(FileFinding(key, "inconsistent", str(exc)))
        else:
            findings.append(FileFinding(key, present))
    return findings


def reconcile_artifact_storage(database_url: str, storage: ArtifactStorage) -> StorageReport:
    """Read-only catalog reconciliation. Recheck offline before moving any files."""
    with psycopg.connect(database_url) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SET TRANSACTION READ ONLY")
        require_artifact_storage(conn, storage)
        source_rows = conn.execute("SELECT storage_key, size_bytes FROM source_artifacts ORDER BY storage_key").fetchall()
        published_rows = conn.execute("""
            SELECT output.storage_key, output.size_bytes, task.status = 'succeeded' AND attempt.status = 'succeeded'
            FROM workflow_published_artifacts AS output
            JOIN workflow_task_attempts AS attempt USING (workflow_id, task_id, attempt_id)
            JOIN workflow_tasks AS task USING (workflow_id, task_id)
        """).fetchall()
        orphan_rows = _orphan_rows(conn)

    sources = _check_files(storage, source_rows, "registered")
    registered = {key for key, _ in source_rows}
    for key, regular in storage.source_entries().items():
        if key in registered:
            continue
        if not regular:
            sources.append(FileFinding(key, "inconsistent", "Unregistered entry is not a singly linked regular file"))
        else:
            sources.append(FileFinding(key, "partial" if key.startswith("sources/.partial-") else "unregistered"))
    published = _check_files(storage, ((key, size) for key, size, official in published_rows if official), "published")
    published.extend(
        FileFinding(key, "inconsistent", "Ledger entry has no succeeded owning task and attempt")
        for key, _, official in published_rows if not official
    )
    return StorageReport(
        tuple(sorted(sources, key=lambda finding: finding.storage_key)),
        tuple(sorted(published, key=lambda finding: finding.storage_key)),
        _orphan_directories(storage, orphan_rows),
    )
