import os
from pathlib import Path
from threading import Event
from time import monotonic
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from artifact_storage import ArtifactStorage
from workflow_artifacts import bind_artifact_storage


@pytest.fixture
def isolated_database():
    database_url = os.getenv("MEDIAQUEUE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Set MEDIAQUEUE_TEST_DATABASE_URL to run database tests")
    if conninfo_to_dict(database_url).get("dbname") != "mediaqueue_test":
        pytest.fail("Use the mediaqueue_test database.")

    schema_name = f"workflow_test_{uuid4().hex}"
    schema = sql.Identifier(schema_name)
    schema_url = make_conninfo(
        database_url, options=f"-c search_path={schema_name} -c statement_timeout=15000"
    )

    with psycopg.connect(database_url) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))

    try:
        yield schema_url
    finally:
        with psycopg.connect(database_url) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.fixture
def legacy_workflow_database(isolated_database):
    migration = Path(__file__).resolve().parents[1] / "db" / "003_create_workflows.sql"
    with psycopg.connect(isolated_database) as conn:
        conn.execute(migration.read_text())
    return isolated_database


@pytest.fixture
def workflow_attempt_database(legacy_workflow_database):
    migration = Path(__file__).resolve().parents[1] / "db" / "004_create_workflow_task_attempts.sql"
    with psycopg.connect(legacy_workflow_database) as conn:
        conn.execute(migration.read_text())
    return legacy_workflow_database


@pytest.fixture
def workflow_artifact_database(workflow_attempt_database):
    migration = Path(__file__).resolve().parents[1] / "db" / "005_create_workflow_artifacts.sql"
    with psycopg.connect(workflow_attempt_database) as conn:
        conn.execute(migration.read_text())
    return workflow_attempt_database


@pytest.fixture
def workflow_runtime_database(workflow_artifact_database):
    migration = Path(__file__).resolve().parents[1] / "db" / "006_harden_workflow_runtime.sql"
    with psycopg.connect(workflow_artifact_database) as conn:
        conn.execute(migration.read_text())
    return workflow_artifact_database


@pytest.fixture
def workflow_database(workflow_runtime_database):
    migration = Path(__file__).resolve().parents[1] / "db" / "008_observe_workflow_lifecycle.sql"
    with psycopg.connect(workflow_runtime_database) as conn:
        conn.execute(migration.read_text())
    return workflow_runtime_database


@pytest.fixture
def storage(tmp_path, workflow_database):
    artifact_storage = ArtifactStorage(tmp_path / "managed")
    bind_artifact_storage(workflow_database, artifact_storage)
    return artifact_storage


@pytest.fixture
def wait_for_blocker():
    def wait(observer, application_name, blocker_pid):
        deadline = monotonic() + 8
        poll = Event()
        while monotonic() < deadline:
            row = observer.execute(
                "SELECT pid, pg_blocking_pids(pid) FROM pg_stat_activity WHERE application_name = %s",
                (application_name,),
            ).fetchone()
            if row is not None and blocker_pid in row[1]:
                return row[0]
            poll.wait(0.01)
        pytest.fail(f"PostgreSQL did not report {application_name!r} waiting on PID {blocker_pid}")

    return wait


@pytest.fixture(scope="session")
def media_tools():
    from media.tools import MediaTools

    return MediaTools.from_environment()


@pytest.fixture(scope="session")
def media_operations(media_tools):
    from media.operations import create_operations

    return create_operations(media_tools)


@pytest.fixture(scope="session")
def media_sources(tmp_path_factory, media_tools, media_operations):
    from examples.media_workflow import generate_sample

    folder = tmp_path_factory.mktemp("media-sources")
    audio, silent = folder / "audio", folder / "silent"
    generate_sample(media_tools, audio)
    generate_sample(media_tools, silent, with_audio=False)
    return audio, silent


@pytest.fixture
def media_experiment_database():
    database = os.getenv("MEDIAQUEUE_TEST_DATABASE_URL")
    if not database:
        pytest.skip("Set MEDIAQUEUE_TEST_DATABASE_URL to run database tests")
    if conninfo_to_dict(database).get("dbname") != "mediaqueue_test":
        pytest.fail("Use the mediaqueue_test database.")
    return database


@pytest.fixture
def api_database(workflow_database):
    root = Path(__file__).resolve().parents[1] / "db"
    with psycopg.connect(workflow_database) as conn:
        for name in ("001_create_jobs.sql", "002_add_job_operation.sql", "007_add_legacy_workflow_mappings.sql"):
            conn.execute((root / name).read_text())
    return workflow_database


@pytest.fixture
def api_client(api_database, storage, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import main

    monkeypatch.setenv("DATABASE_URL", api_database)
    monkeypatch.setenv("MEDIAQUEUE_STORAGE_ROOT", str(storage.root))
    for name in ("UPLOAD_DIR", "THUMBNAIL_DIR"):
        folder = tmp_path / name.lower()
        folder.mkdir()
        monkeypatch.setattr(main, name, folder)
    return TestClient(main.app)


@pytest.fixture
def api_source(api_client, media_sources):
    with media_sources[0].open("rb") as stream:
        created = api_client.post("/sources", files={"file": ("source.mp4", stream, "video/mp4")})
    assert created.status_code == 201
    return created.json()
