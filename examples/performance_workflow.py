"""Bounded, disposable demonstrations of the MediaQueue timing boundaries."""

import argparse
import json
import os
import re
import subprocess
import sys
from contextlib import contextmanager, nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from uuid import UUID, uuid4

import psycopg

from artifact_storage import ArtifactStorage
from examples.api_workflow import LocalAPI, run as run_http
from examples.media_recovery import finalize_recovery, run_scenario
from examples.media_workflow import generate_sample
from examples.media_workload import WORKLOADS, digest, generate_source, parallel_specs
from examples.parallel_media_workflow import Experiment, ROOT, isolated_catalog, require, wait_for
from examples.resource_observer import ResourceObserver
from media.operations import CONTRACTS, VIDEO_TYPE
from media.tools import MediaTools
from performance import json_value, trace_summary, workflow_measurements
from telemetry import Recorder, span, use_recorder
from workflow_artifacts import bind_artifact_storage, register_source_artifact
from workflow_engine import get_workflow_status
from workflow_spec import SourceRef, TaskOutputRef, TaskSpec
from workflow_store import save_artifact_workflow


def _write_report(path, data):
    with path.open("x") as output:
        json.dump(data, output, default=json_value, indent=2)
        output.write("\n")


def _prepare_catalog(db, *, api):
    migrations = ["008_observe_workflow_lifecycle.sql"]
    if api:
        migrations[:0] = ["001_create_jobs.sql", "002_add_job_operation.sql", "007_add_legacy_workflow_mappings.sql"]
    with psycopg.connect(db) as conn:
        for name in migrations:
            conn.execute((ROOT / "db" / name).read_text())


@contextmanager
def _services(db, storage, output, env, *, workers, api=False, recovery=True):
    processes = {}

    def start(name, arguments, role):
        path = output / (name + ".log")
        with path.open("w") as log:
            process = subprocess.Popen(
                [sys.executable, *arguments],
                cwd=ROOT,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                env=env
                | {"DATABASE_URL": db, "MEDIAQUEUE_STORAGE_ROOT": str(storage.root), "MEDIAQUEUE_TELEMETRY_ROLE": role},
            )
        processes[name] = process, path
        return path

    def logs_started():
        for name, (process, log) in processes.items():
            if process.poll() is not None:
                raise RuntimeError(f"{name} stopped during startup: {log.read_text()[-1800:]}")
        return all("Starting workflow worker" in processes[f"media-{i}"][1].read_text() for i in range(workers))

    try:
        with span("experiment.worker_startup", workers=workers):
            for index in range(workers):
                start(
                    f"media-{index}",
                    [
                        "-m",
                        "workflow_cli",
                        "worker",
                        "--queue",
                        "artifact",
                        "--registry",
                        "media.operations:create_operations",
                        "--storage-root",
                        str(storage.root),
                        "--worker-id",
                        f"media-{index}",
                        "--poll-seconds",
                        "0.10",
                    ],
                    "worker",
                )
            wait_for(logs_started, "media worker startup")
        if recovery:
            start("recovery", ["-m", "workflow_cli", "recover", "--poll-seconds", "0.10"], "recovery")
        url = None
        if api:
            log = start("api", ["-m", "uvicorn", "main:app", "--host", "127.0.0.1", "--port", "0"], "api")

            def published_port():
                logs_started()
                return re.search(r"http://127\.0\.0\.1:(\d+)", log.read_text())

            port = wait_for(published_port, "loopback API startup")[1]
            url = f"http://127.0.0.1:{port}"
        yield url, {name: process.pid for name, (process, _) in processes.items()}
    finally:
        with span("experiment.service_shutdown"):
            for process, _ in processes.values():
                if process.poll() is None:
                    process.terminate()
            for process, _ in processes.values():
                try:
                    process.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def _engine_workflow(db, storage, source, scenario):
    with source.open("rb") as stream:
        registered = register_source_artifact(db, storage, stream, VIDEO_TYPE)
    if scenario == "parallel":
        specs = parallel_specs(registered, WORKLOADS["moderate"])
    else:
        specs = [
            TaskSpec("compress", "media.compress", {"video": SourceRef(registered)}, {"max_height": 120}),
            TaskSpec(
                "trim",
                "media.trim",
                {"video": TaskOutputRef("compress", "video")},
                {"start_seconds": 2, "end_seconds": 3.5},
            ),
            TaskSpec(
                "thumbnail", "media.thumbnail", {"video": TaskOutputRef("trim", "video")}, {"timestamp_seconds": 0.5}
            ),
        ]
    started = perf_counter_ns()
    workflow_id = save_artifact_workflow(db, specs, CONTRACTS)
    acknowledged = perf_counter_ns()

    def status():
        value = get_workflow_status(db, workflow_id).value
        return value if value in ("failed", "succeeded") else None

    terminal = wait_for(status, "terminal workflow", timeout=180)
    observed = perf_counter_ns()
    require(terminal == "succeeded", f"Workflow {workflow_id} failed")
    return workflow_id, {
        "registered_source_id": registered,
        "submission_ack_ns": acknowledged - started,
        "ack_to_terminal_poll_ns": observed - acknowledged,
        "submission_to_terminal_poll_ns": observed - started,
        "source_sha256": digest(source),
    }


@contextmanager
def _subprocess_telemetry(env):
    """Expose this run's recorder configuration to the existing fault harness."""
    names = ("MEDIAQUEUE_TELEMETRY_DIR", "MEDIAQUEUE_TELEMETRY_MODE", "MEDIAQUEUE_EXPERIMENT_ID")
    previous = {key: os.getenv(key) for key in names}
    try:
        for name in names:
            os.environ[name] = env[name]
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def _recovery(db, schema, scratch, env):
    with _subprocess_telemetry(env):
        exp = Experiment(db, schema, scratch, WORKLOADS["light"], scenario="prepared", workers=2)
        try:
            exp.verify_initial()
            exp.start("recovery", command="recover")
            run_scenario(exp)
            require(exp.terminal() == "succeeded", "Replacement failed")
            exp.stop()
            finalize_recovery(exp)
            return exp.workflow, exp.details["recovery"]
        except BaseException:
            exp.stop(cancel=True)
            raise


def run_case(database, output, scenario, *, mode, sample_seconds=0.25, postgres_pid=None, fixed_source=None):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    trace = output / "traces"
    experiment_id = uuid4()
    workers = 2 if scenario in ("parallel", "api", "recovery") else 1
    env = dict(
        os.environ,
        MEDIAQUEUE_TELEMETRY_DIR=str(trace),
        MEDIAQUEUE_TELEMETRY_MODE=mode,
        MEDIAQUEUE_EXPERIMENT_ID=str(experiment_id),
    )
    destination = Recorder(trace, experiment_id=experiment_id, role="driver", mode=mode) if mode != "off" else None
    try:
        with (
            use_recorder(destination),
            span("experiment.case", scenario=scenario, workers=workers) as case,
            isolated_catalog(database, lifecycle=False) as (db, schema),
            TemporaryDirectory(prefix="mq-measure-") as tmp,
        ):
            scratch = Path(tmp)
            _prepare_catalog(db, api=scenario == "api")
            if scenario == "recovery":
                workflow_id, measurements = _recovery(db, schema, scratch, env)
            else:
                source = fixed_source if fixed_source is not None else scratch / "source.mp4"
                if fixed_source is None:
                    tools = MediaTools.from_environment()
                    if scenario in ("parallel", "api"):
                        generate_source(tools, WORKLOADS["moderate"], source)
                    else:
                        generate_sample(tools, source)
                storage = ArtifactStorage(scratch / "managed")
                bind_artifact_storage(db, storage)
                with _services(
                    db, storage, output, env, workers=workers, api=scenario == "api", recovery=fixed_source is None
                ) as (url, roles):
                    observer = None
                    if scenario in ("api", "parallel"):
                        if postgres_pid:
                            roles["postgresql"] = postgres_pid
                        observer = ResourceObserver(
                            output / "resources.jsonl", roles, experiment_id=experiment_id, interval=sample_seconds
                        )
                    with observer or nullcontext():
                        if scenario == "api":
                            downloaded = output / "downloads"
                            downloaded.mkdir()
                            evidence = run_http(LocalAPI(url), tools, source, downloaded)
                            _write_report(output / "http.json", evidence)
                            workflow_id = UUID(evidence["workflow"]["workflow_id"])
                            measurements = evidence["client_timings"]
                        else:
                            workflow_id, measurements = _engine_workflow(db, storage, source, scenario)
                    if observer is not None:
                        measurements["resources"] = observer.summary
                measurements["managed_logical_bytes"] = sum(
                    path.stat().st_size for path in storage.root.rglob("*") if path.is_file()
                )
            case.bind(workflow_id=workflow_id)
            report = workflow_measurements(db, workflow_id, worker_count=workers)
    finally:
        if destination is not None:
            destination.close()
    summary = (
        trace_summary(trace, report, experiment_id=str(experiment_id))
        if destination
        else {"trace_status": "disabled", "files": []}
    )
    result = {
        "scenario": scenario,
        "mode": mode,
        "experiment_id": experiment_id,
        "measurements": measurements,
        "lifecycle": report,
        "telemetry": summary,
    }
    _write_report(output / "report.json", result)
    print(f"{scenario} {mode} {workflow_id} {report['status']} {output / 'report.json'}", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario", choices=("linear", "parallel", "api", "recovery", "overhead", "all"), default="all"
    )
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--sample-seconds", default=0.25, type=float)
    parser.add_argument("--postgres-pid", type=int, help="Optional PID of the dedicated local PostgreSQL postmaster")
    args = parser.parse_args()
    database = os.getenv("MEDIAQUEUE_EXPERIMENT_DATABASE_URL")
    if not database:
        parser.error("Set MEDIAQUEUE_EXPERIMENT_DATABASE_URL to a dedicated local experiment or test database.")
    output = args.output_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    scenarios = ("linear", "parallel", "api", "recovery", "overhead") if args.scenario == "all" else (args.scenario,)
    for scenario in scenarios:
        if scenario != "overhead":
            run_case(
                database,
                output / scenario,
                scenario,
                mode="detail",
                sample_seconds=args.sample_seconds,
                postgres_pid=args.postgres_pid,
            )
            continue
        with TemporaryDirectory(prefix="mq-overhead-") as scratch:
            source = Path(scratch) / "fixture.mp4"
            generate_sample(MediaTools.from_environment(), source)
            overhead = []
            for mode in ("off", "basic", "detail", "detail", "basic", "off"):
                result = run_case(
                    database, output / f"overhead-{len(overhead) + 1}-{mode}", "linear", mode=mode, fixed_source=source
                )
                overhead.append(
                    {
                        "mode": mode,
                        "client": result["measurements"],
                        "observed_db_seconds": result["lifecycle"]["observed_db_makespan_seconds"],
                        "trace_bytes": sum(item["bytes"] for item in result["telemetry"]["files"]),
                        "trace_spans": sum(item["span_count"] for item in result["telemetry"]["files"]),
                    }
                )
            _write_report(output / "overhead.json", overhead)


if __name__ == "__main__":
    main()
