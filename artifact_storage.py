"""Managed POSIX file storage for sources, attempt staging, and publication copies."""

import errno
import io
import logging
import os
import re
import shutil
import stat
from collections.abc import Collection, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Literal
from uuid import UUID, uuid4

from telemetry import span
from workflow_spec import SemanticValidationError, validate_slot


class ArtifactError(ValueError):
    """A binding, file, or prepared result violates an artifact invariant."""


class MissingArtifactError(ArtifactError):
    """The database references a file absent from managed storage."""


class StorageConfigurationError(ArtifactError):
    """The local storage root is missing its catalog binding or belongs to another catalog."""


logger = logging.getLogger(__name__)
_UUID_HEX = re.compile(r"[0-9a-f]{32}")
_SOURCE_ENTRY = re.compile(r"(?:\.partial-)?[0-9a-f]{32}")
_NAMESPACE_FILE = ".mediaqueue-namespace"
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def _output_name(name: str) -> None:
    try:
        validate_slot(name)
    except SemanticValidationError as exc:
        raise ArtifactError(f"Unsafe output name: {name!r}") from exc


def source_key(artifact_id: UUID) -> str:
    return f"sources/{artifact_id.hex}"


def published_key(workflow_id: UUID, attempt_id: UUID, output_name: str) -> str:
    _output_name(output_name)
    return f"published/{workflow_id.hex}/{attempt_id.hex}/{output_name}"


def _file_parts(key: str) -> list[str]:
    parts = key.split("/")
    if len(parts) == 2 and parts[0] == "sources" and _UUID_HEX.fullmatch(parts[1]):
        return parts
    if len(parts) == 4 and parts[0] == "published" and all(_UUID_HEX.fullmatch(p) for p in parts[1:3]):
        _output_name(parts[3])
        return parts
    raise ArtifactError(f"Invalid managed storage key: {key!r}")


@dataclass(frozen=True, slots=True)
class PreparedOutput:
    name: str
    size_bytes: int


@dataclass(frozen=True, slots=True)
class PreparedOutputs:
    workflow_id: UUID
    task_id: str
    attempt_id: UUID
    files: tuple[PreparedOutput, ...]


def _sync_directory(directory: int) -> None:
    try:
        with span("storage.directory_sync", detail=True):
            os.fsync(directory)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
            raise
        logger.warning("The managed filesystem does not support directory fsync")


class ArtifactStorage:
    def __init__(self, root: Path) -> None:
        root = Path(root).absolute()
        self.root = root.parent.resolve() / root.name
        try:
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
            with self._directory(()):
                pass
        except OSError as exc:
            raise ArtifactError("Cannot open the managed storage root") from exc

    @contextmanager
    def _directory(
        self, parts: Collection[str], *, create: bool = False, exclusive: bool = False
    ) -> Iterator[int]:
        # Each component is opened relative to a held parent descriptor. Symlinks
        # are rejected even if a component changes between mkdir and open.
        with ExitStack() as stack:
            directory = os.open(self.root, _DIR_FLAGS)
            stack.callback(os.close, directory)
            for index, name in enumerate(parts):
                if create:
                    try:
                        os.mkdir(name, mode=0o700, dir_fd=directory)
                    except FileExistsError:
                        if exclusive and index == len(parts) - 1:
                            raise
                    _sync_directory(directory)
                directory = os.open(name, _DIR_FLAGS, dir_fd=directory)
                stack.callback(os.close, directory)
            yield directory

    @staticmethod
    @contextmanager
    def _regular_file(directory: int, name: str) -> Iterator[BinaryIO]:
        fd = os.open(name, _READ_FLAGS, dir_fd=directory)
        with os.fdopen(fd, "rb") as stream:
            with span("storage.inspect_regular", detail=True):
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ArtifactError(f"Artifact {name!r} must be a regular file with one link")
            yield stream

    @staticmethod
    def _copy_new(source: BinaryIO, directory: int, name: str) -> int:
        temporary = f".partial-{uuid4().hex}"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
        try:
            with os.fdopen(fd, "wb") as target, span("storage.copy_bytes", detail=True) as timing:
                with timing.phase("stream_copy_ns"):
                    shutil.copyfileobj(source, target)
                    target.flush()
                os.fchmod(target.fileno(), 0o444)
                with timing.phase("file_sync_ns"):
                    os.fsync(target.fileno())
                size = os.fstat(target.fileno()).st_size
                timing.set(bytes=size)
            # Linking a completed temporary file installs a new name only if it is absent.
            os.link(temporary, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
        finally:
            os.unlink(temporary, dir_fd=directory)
        _sync_directory(directory)
        return size

    def read_namespace(self) -> UUID | None:
        """Read a bounded, no-follow marker. An absent marker is an unbound root."""
        try:
            with self._directory(()) as directory, self._regular_file(directory, _NAMESPACE_FILE) as stream:
                marker = stream.read(34)
            if not re.fullmatch(rb"[0-9a-f]{32}\n", marker):
                raise StorageConfigurationError("Invalid artifact storage namespace marker")
            return UUID(marker.decode("ascii").strip())
        except FileNotFoundError:
            return None
        except StorageConfigurationError:
            raise
        except (OSError, ArtifactError) as exc:
            raise StorageConfigurationError("Cannot read the artifact storage namespace marker") from exc

    def install_namespace(self, namespace_id: UUID) -> None:
        """Install the catalog's marker exclusively, without replacing another catalog's marker."""
        if self.read_namespace() is None:
            try:
                marker = io.BytesIO(f"{namespace_id.hex}\n".encode("ascii"))
                with self._directory(()) as directory:
                    self._copy_new(marker, directory, _NAMESPACE_FILE)
            except FileExistsError:
                pass  # A competing bind installed a marker. Verify its identity below.
            except OSError as exc:
                raise StorageConfigurationError("Cannot install the artifact storage namespace marker") from exc
        if self.read_namespace() != namespace_id:
            raise StorageConfigurationError("Artifact storage root belongs to a different catalog")

    def source_entries(self) -> dict[str, bool]:
        """List engine-shaped source and temporary names without following links."""
        try:
            with self._directory(("sources",)) as directory:
                entries = {}
                for name in sorted(os.listdir(directory)):
                    if _SOURCE_ENTRY.fullmatch(name):
                        try:
                            info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        entries[f"sources/{name}"] = stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                return entries
        except FileNotFoundError:
            return {}
        except OSError as exc:
            raise ArtifactError("Cannot inspect the managed source directory") from exc

    def copy_source(self, stream: BinaryIO, artifact_id: UUID) -> int:
        """Copy caller-opened binary data into the managed source directory."""
        try:
            with self._directory(("sources",), create=True) as directory:
                return self._copy_new(stream, directory, artifact_id.hex)
        except (OSError, TypeError) as exc:
            raise ArtifactError("Cannot create the managed source copy") from exc

    def create_staging(self, workflow_id: UUID, attempt_id: UUID) -> Path:
        """Create a fresh private staging directory for an artifact attempt."""
        parts = ("staging", workflow_id.hex, attempt_id.hex)
        try:
            with self._directory(parts, create=True, exclusive=True):
                return self.root.joinpath(*parts)
        except OSError as exc:
            raise ArtifactError("Cannot create a fresh attempt staging directory") from exc

    def prepare_outputs(
        self,
        workflow_id: UUID,
        task_id: str,
        attempt_id: UUID,
        expected: Collection[str],
        generated: Iterable[str],
    ) -> PreparedOutputs:
        """Validate declared output names and copy closed staging files to new inodes."""
        if isinstance(generated, (str, bytes)):
            raise ArtifactError("Handlers must return an iterable of named outputs")
        try:
            names = tuple(generated)
        except TypeError as exc:
            raise ArtifactError("Handlers must return an iterable of named outputs") from exc
        for name in names:
            _output_name(name)
        if len(set(names)) != len(names):
            raise ArtifactError("Handler returned duplicate output names")
        if set(names) != set(expected):
            raise ArtifactError("Handler outputs do not match the required output names")

        files = []
        if names:
            ids = (workflow_id.hex, attempt_id.hex)
            try:
                with (
                    self._directory(("staging", *ids)) as source_dir,
                    self._directory(("published", *ids), create=True, exclusive=True) as published_dir,
                ):
                    for name in names:
                        with span("artifact.publication_copy", output_name=name) as timing, self._regular_file(source_dir, name) as stream:
                            before = os.fstat(stream.fileno())
                            size = self._copy_new(stream, published_dir, name)
                            timing.set(bytes=size)
                            after = os.fstat(stream.fileno())
                            if size != before.st_size or after.st_mtime_ns != before.st_mtime_ns:
                                raise ArtifactError(f"Staging file {name!r} changed during preparation")
                        files.append(PreparedOutput(name, size))
            except OSError as exc:
                raise ArtifactError("Cannot prepare files from the attempt's staging directory") from exc
        return PreparedOutputs(workflow_id, task_id, attempt_id, tuple(files))

    def resolve(self, key: str, expected_size: int) -> Path:
        """Validate a managed file and return its path for trusted readers."""
        parts = _file_parts(key)
        try:
            with self._directory(parts[:-1]) as directory, self._regular_file(directory, parts[-1]) as stream:
                actual_size = os.fstat(stream.fileno()).st_size
                if actual_size != expected_size:
                    raise ArtifactError(f"Artifact size does not match its metadata: {key!r} "
                                        f"(expected {expected_size}, found {actual_size})")
        except FileNotFoundError as exc:
            raise MissingArtifactError(f"Cannot open managed artifact: {key!r} is missing") from exc
        except OSError as exc:
            raise ArtifactError(f"Cannot open managed artifact: {key!r}") from exc
        return self.root.joinpath(*parts)

    def validate_prepared(self, result: PreparedOutputs) -> None:
        for output in result.files:
            self.resolve(published_key(result.workflow_id, result.attempt_id, output.name), output.size_bytes)

    def existing_attempt_directory(
        self, area: Literal["staging", "published"], workflow_id: UUID, attempt_id: UUID
    ) -> Path | None:
        if area not in ("staging", "published"):
            raise ArtifactError("Invalid attempt storage area")
        parts = (area, workflow_id.hex, attempt_id.hex)
        try:
            with self._directory(parts):
                return self.root.joinpath(*parts)
        except OSError as exc:
            if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP):
                return None
            raise ArtifactError("Cannot inspect attempt storage") from exc
