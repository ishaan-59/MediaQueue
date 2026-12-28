"""Record the effective settings and the exact inputs to comparable trials."""

import hashlib
import importlib.metadata
import os
import platform
import re
import shutil
import subprocess
import sys
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter_ns

import psutil
import psycopg
from psycopg.conninfo import make_conninfo

from examples.media_workload import WORKLOADS, digest, generate_source, source_arguments, video_properties
from examples.parallel_media_workflow import EXPERIMENT_DATABASES, ROOT
from media.operations import OPERATION_DEFAULTS, SOFTWARE_PRESET
from media.probe import inspect_video
from workflow_cli import _parser


PACKAGES = ("fastapi", "starlette", "uvicorn", "psycopg", "psycopg-binary", "pydantic", "python-multipart", "psutil")
PG_SETTINGS = (
    "server_version",
    "block_size",
    "shared_buffers",
    "work_mem",
    "effective_cache_size",
    "max_connections",
    "max_worker_processes",
    "max_parallel_workers",
    "max_parallel_workers_per_gather",
    "jit",
    "fsync",
    "synchronous_commit",
    "full_page_writes",
    "checkpoint_timeout",
    "max_wal_size",
    "wal_level",
    "track_io_timing",
    "autovacuum",
    "default_transaction_isolation",
)


def _command(*command):
    try:
        return subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True, timeout=4).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def conditions():
    memory = psutil.virtual_memory()
    load_averages = os.getloadavg() if hasattr(os, "getloadavg") else None
    power_source, limits = None, None
    if platform.system() == "Darwin" and shutil.which("pmset"):
        battery = _command("pmset", "-g", "batt") or ""
        match = re.search(r"'(AC Power|Battery Power|UPS Power)'", battery)
        power_source = match[1] if match else None
        thermal = _command("pmset", "-g", "therm") or ""
        observed = re.findall(r"(CPU_Scheduler_Limit|CPU_Available_CPUs|CPU_Speed_Limit)\s*=\s*(\d+)", thermal)
        limits = {key: int(value) for key, value in observed} or None
    return {
        "at": datetime.now(UTC).isoformat(),
        "available_memory_bytes": memory.available,
        "load_average": load_averages,
        "power_source": power_source,
        "thermal_cpu_limits": limits,
    }


def _source_fingerprint():
    root_files = (
        "main.py",
        "legacy_paths.py",
        "telemetry.py",
        "performance.py",
        "artifact_storage.py",
        "workflow.py",
        "workflow_artifacts.py",
        "workflow_cli.py",
        "workflow_engine.py",
        "workflow_spec.py",
        "workflow_store.py",
    )
    files = [ROOT / name for name in root_files]
    for directory, pattern in (
        ("api", "*.py"),
        ("media", "*.py"),
        ("db", "00*.sql"),
        ("examples", "*.py"),
        ("examples/benchmark", "*.py"),
    ):
        files.extend(path for path in (ROOT / directory).glob(pattern) if path.name not in {"figures.py", "report.py"})
    hashes = {str(path.relative_to(ROOT)): digest(path) for path in sorted(files)}
    combined = hashlib.sha256("\n".join(f"{name} {value}" for name, value in hashes.items()).encode()).hexdigest()
    return {"sha256": combined, "files": hashes}


def controls(tools):
    cli = _parser()
    worker = cli.parse_args(["worker", "--queue", "artifact", "--registry", "media.operations:create_operations"])
    recovery = cli.parse_args(["recover"])
    return {
        "worker_poll_seconds": worker.poll_seconds,
        "recovery_poll_seconds": recovery.poll_seconds,
        "recovery_batch_size": recovery.batch_size,
        "lease_seconds": worker.lease_seconds,
        "heartbeat_seconds": worker.heartbeat_seconds,
        "driver_poll_seconds": 0.20,
        "http_poll_seconds": 0.20,
        "trial_timeout_seconds": 240,
        "resource_sleep_seconds": 1,
        "ffmpeg_timeout_seconds": tools.ffmpeg_timeout,
        "ffprobe_timeout_seconds": tools.ffprobe_timeout,
        "encoder": "libx264",
        "preset": SOFTWARE_PRESET,
        "encoder_threads": "automatic",
        "audio": "AAC, 48000 Hz, input channel layout preserved by default",
        "media_defaults": {name: dict(values) for name, values in OPERATION_DEFAULTS.items()},
        "telemetry_capacity": 1024,
        "telemetry_idle_every": 16,
        "telemetry_max_bytes": 32 * 1024**2,
        "storage": "local managed staging and independent synchronized copies",
        "source_registration": "per-trial managed copy or HTTP upload",
        "catalog": "fresh experiment schema per trial with migration 008",
    }


def capture_environment(database, tools, *, postgres_pid):
    status = _command("git", "status", "--porcelain")
    restart_options = make_conninfo(database, connect_timeout=5, options="-c statement_timeout=12000")
    with psycopg.connect(restart_options) as connection:
        if connection.info.dbname not in EXPERIMENT_DATABASES or not (
            connection.info.host.startswith("/") or connection.info.host in {"localhost", "127.0.0.1", "::1"}
        ):
            raise ValueError("Use a dedicated local mediaqueue_experiments or mediaqueue_test database")
        (pg_start,) = connection.execute("SELECT pg_postmaster_start_time()").fetchone()
        if postgres_pid is not None:
            (backend,) = connection.execute("SELECT pg_backend_pid()").fetchone()
            owner = psutil.Process(backend).parent()
            if owner is None or owner.pid != postgres_pid:
                raise ValueError("The resource PostgreSQL PID must be the parent of the experiment connection")
        postgres = {
            "transport": "unix_socket" if connection.info.host.startswith("/") else "loopback",
            "settings": {
                name: {"value": setting, "unit": unit}
                for name, setting, unit in connection.execute(
                    "SELECT name, setting, unit FROM pg_settings WHERE name = ANY(%s::text[]) ORDER BY name",
                    (list(PG_SETTINGS),),
                )
            },
        }
    media = tools.check_environment()
    return {
        "git_revision": _command("git", "rev-parse", "HEAD"),
        "dirty_tree": None if status is None else bool(status),
        "runtime_sources": _source_fingerprint(),
        "python": platform.python_version(),
        "python_executable": sys.executable,
        "dependencies": {name: importlib.metadata.version(name) for name in PACKAGES},
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "logical_cpus": psutil.cpu_count(),
        "machine_memory_bytes": psutil.virtual_memory().total,
        "starting_conditions": conditions(),
        "tools": {
            "ffmpeg": str(tools.ffmpeg),
            "ffmpeg_version": media.ffmpeg_version,
            "ffprobe": str(tools.ffprobe),
            "ffprobe_version": media.ffprobe_version,
        },
        "postgres": postgres,
        "postgres_started_at": pg_start.astimezone(UTC).isoformat(),
        "postgres_observer_pid": postgres_pid,
    }


def fixture(directory, profile, tools, *, expected=None):
    workload = WORKLOADS[profile]
    path = (directory / f"{profile}.mp4").resolve()
    relative_path = str(path.relative_to(directory.parent))
    if expected is not None:
        if (
            expected["path"] != relative_path
            or not path.is_file()
            or path.stat().st_size != expected["bytes"]
            or digest(path) != expected["sha256"]
        ):
            raise ValueError(f"Benchmark fixture changed or is missing: {profile}")
        return expected
    path.unlink(missing_ok=True)
    started = perf_counter_ns()
    generate_source(tools, workload, path)
    generation_seconds = (perf_counter_ns() - started) / 1e9
    return {
        "path": relative_path,
        "sha256": digest(path),
        "bytes": path.stat().st_size,
        "profile": asdict(workload),
        "properties": video_properties(inspect_video(tools, path)),
        "generation_seconds": generation_seconds,
        "ffmpeg_arguments": source_arguments(workload, Path("@fixture"))[:-1] + ["@fixture"],
    }
