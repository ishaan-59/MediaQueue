import errno
import io
import os
import stat
from uuid import uuid4

import pytest

from artifact_storage import ArtifactError, ArtifactStorage, published_key, source_key
from workflow_spec import OperationContract, SemanticValidationError, TaskOutputRef


def test_source_copy_is_immutable_and_validates_expected_size(tmp_path):
    storage = ArtifactStorage(tmp_path / "managed")
    artifact_id = uuid4()
    source = io.BytesIO(b"original")
    assert storage.copy_source(source, artifact_id) == 8
    source.seek(0)
    source.write(b"modified")
    path = storage.resolve(source_key(artifact_id), 8)
    assert path.read_bytes() == b"original"
    assert path.stat().st_mode & 0o222 == 0
    with pytest.raises(ArtifactError, match="source copy"):
        storage.copy_source(source, artifact_id)
    with pytest.raises(ArtifactError, match="size"):
        storage.resolve(source_key(artifact_id), 9)


def test_files_remain_synced_when_directory_sync_is_unsupported(tmp_path, monkeypatch):
    fsync = os.fsync
    synced = []

    def fsync_with_unsupported_directories(descriptor):
        mode = os.fstat(descriptor).st_mode
        synced.append(mode)
        if stat.S_ISDIR(mode):
            raise OSError(errno.EINVAL, "directory sync not supported")
        fsync(descriptor)

    monkeypatch.setattr(os, "fsync", fsync_with_unsupported_directories)
    storage = ArtifactStorage(tmp_path / "managed")
    artifact_id = uuid4()
    assert storage.copy_source(io.BytesIO(b"sample"), artifact_id) == 6
    assert any(stat.S_ISDIR(mode) for mode in synced)
    assert any(stat.S_ISREG(mode) for mode in synced)
    assert storage.resolve(source_key(artifact_id), 6).read_bytes() == b"sample"


@pytest.mark.parametrize("key", ["../outside", "/etc/passwd", "sources/../../outside", "staging/work/attempt/file"])
def test_storage_never_treats_arbitrary_paths_as_keys(tmp_path, key):
    with pytest.raises(ArtifactError, match="Invalid managed storage key"):
        ArtifactStorage(tmp_path / "managed").resolve(key, 0)


@pytest.mark.parametrize("name", ["../outside", "sub/file", "a\\b", "..", "BadName", "a.txt", "a\x00b"])
def test_unsafe_output_names_rejected_before_file_operations(tmp_path, name):
    with pytest.raises(SemanticValidationError, match="slot name"):
        OperationContract("op", "1", outputs={name: "text"})
    with pytest.raises(SemanticValidationError, match="slot name"):
        TaskOutputRef("producer", name)
    with pytest.raises(ArtifactError, match="Unsafe output name"):
        ArtifactStorage(tmp_path / "managed").prepare_outputs(uuid4(), "task", uuid4(), {"out"}, [name])


def test_symlink_directory_cannot_escape_managed_root(tmp_path):
    storage = ArtifactStorage(tmp_path / "managed")
    outside = tmp_path / "outside"
    outside.mkdir()
    (storage.root / "staging").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ArtifactError, match="staging directory"):
        storage.create_staging(uuid4(), uuid4())
    assert list(outside.iterdir()) == []


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory", "fifo"])
def test_unsafe_staged_entries_are_rejected(tmp_path, kind):
    storage = ArtifactStorage(tmp_path / "managed")
    workflow_id, attempt_id = uuid4(), uuid4()
    staging = storage.create_staging(workflow_id, attempt_id)
    outside = tmp_path / "outside"
    outside.write_bytes(b"data")
    path = staging / "out"
    if kind == "symlink":
        path.symlink_to(outside)
    elif kind == "hardlink":
        os.link(outside, path)
    elif kind == "directory":
        path.mkdir()
    else:
        os.mkfifo(path)

    with pytest.raises(ArtifactError):
        storage.prepare_outputs(workflow_id, "t", attempt_id, {"out"}, ["out"])
    assert outside.read_bytes() == b"data"


def test_prepared_files_are_attempt_scoped_copies_and_never_overwritten(tmp_path):
    storage = ArtifactStorage(tmp_path / "managed")
    workflow_id, first_id, second_id = uuid4(), uuid4(), uuid4()
    first = storage.create_staging(workflow_id, first_id)
    second = storage.create_staging(workflow_id, second_id)
    first_key = published_key(workflow_id, first_id, "out")

    with (first / "out").open("wb") as lingering:
        lingering.write(b"first")
        lingering.flush()
        first_result = storage.prepare_outputs(workflow_id, "../abstract-task", first_id, {"out"}, ["out"])
        lingering.seek(0)
        lingering.write(b"later")

    (second / "out").write_bytes(b"second")
    second_result = storage.prepare_outputs(workflow_id, "../abstract-task", second_id, {"out"}, ["out"])
    storage.validate_prepared(first_result)
    storage.validate_prepared(second_result)
    first_path = storage.resolve(first_key, 5)
    assert first_path.read_bytes() == b"first"
    assert first_path.stat().st_ino != (first / "out").stat().st_ino
    assert storage.resolve(published_key(workflow_id, second_id, "out"), 6).read_bytes() == b"second"
    with pytest.raises(ArtifactError):
        storage.prepare_outputs(workflow_id, "../abstract-task", first_id, {"out"}, ["out"])


def test_resolver_rejects_symlink_file_or_parent(tmp_path):
    storage = ArtifactStorage(tmp_path / "managed")
    artifact_id = uuid4()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / artifact_id.hex).write_bytes(b"outsider")
    (storage.root / "sources").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ArtifactError):
        storage.resolve(source_key(artifact_id), 8)
