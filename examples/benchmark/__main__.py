"""Run and resume controlled MediaQueue software-only benchmarks."""

import argparse
import os
import shutil
import signal
from contextlib import nullcontext
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns, sleep
from uuid import UUID, uuid4

import psycopg

from api.http import maximum_upload_bytes, submission_limits
from artifact_storage import ArtifactStorage
from examples.api_workflow import LocalAPI
from examples.media_workload import OUTPUTS, WORKLOADS, parallel_specs, verify_media
from examples.parallel_media_workflow import ROOT, isolated_catalog
from examples.resource_observer import ResourceObserver
from media.operations import CONTRACTS, VIDEO_TYPE, create_operations
from media.tools import MediaTools
from performance import workflow_measurements
from telemetry import Recorder, span, use_recorder
from workflow_artifacts import bind_artifact_storage, get_published_artifact, register_source_artifact
from workflow_engine import get_workflow_status
from workflow_store import save_artifact_workflow

from .environment import capture_environment, conditions, controls, fixture
from .measurements import aggregate_occupancy, trial_measurements
from .plan import (
    GROUPS,
    VERSION,
    WORKERS,
    Config,
    finish_trial,
    manifest_trials,
    output_lock,
    read_json,
    read_trial,
    start_trial,
    trial_plan,
    write_json,
)
from .references import capture_plan, equivalence, graph_definition, request_body, run_reference
from .services import Services, services


def _now():
    return datetime.now(UTC).isoformat()


def _terminal(read, owned, *, interval, timeout):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        owned.check_alive()
        status = read()
        if status in ("succeeded", "failed"):
            return status
        sleep(min(interval, max(0, deadline - monotonic())))
    raise TimeoutError("Workflow did not reach a terminal state within the trial timeout")


def _engine_run(database, source_id, workload, settings, owned, result):
    specs = parallel_specs(source_id, workload)
    polls = []
    with span("benchmark.driver") as timing:
        started = perf_counter_ns()
        workflow_id = save_artifact_workflow(database, specs, CONTRACTS)
        acknowledged = perf_counter_ns()
        timing.bind(workflow_id=workflow_id)
        result["workflow_id"] = str(workflow_id)

        def read():
            before = perf_counter_ns()
            status = get_workflow_status(database, workflow_id)
            polls.append({"start_ns": before, "end_ns": perf_counter_ns(), "status": status})
            return status

        _terminal(read, owned, interval=settings["driver_poll_seconds"], timeout=settings["trial_timeout_seconds"])
        observed = polls[-1]["end_ns"]
    result["timings"].update(
        submission_ack_seconds=(acknowledged - started) / 1e9,
        driver_seconds=(observed - started) / 1e9,
        driver_poll_roundtrip_seconds=sum(row["end_ns"] - row["start_ns"] for row in polls) / 1e9,
    )
    result["driver_polls"] = polls


def _http_run(url, source, workload, scratch, settings, owned, result):
    api = LocalAPI(url)
    exchanges = result["http_exchanges"] = {}

    def keep(kind, **fields):
        row = dict(api.last_observation, **fields)
        exchanges.setdefault(kind, []).append(row)
        return row

    def receipt(row):
        return (row["received_ns"] - row["started_ns"]) / 1e9

    uploaded = api.upload("/sources", source, 201)
    upload = keep("upload", source_bytes=source.stat().st_size)
    if uploaded["size_bytes"] != upload["source_bytes"]:
        raise ValueError("HTTP source length differs from the fixture")
    result["timings"]["http_upload_seconds"] = receipt(upload)
    accepted = api.post("/workflows", request_body(UUID(uploaded["artifact_id"]), workload))
    submitted = keep("submission")
    result["workflow_id"] = accepted["workflow_id"]

    def read():
        snapshot = api.request("GET", accepted["status_url"])
        keep("poll", status=snapshot["status"])
        return snapshot["status"]

    status = _terminal(read, owned, interval=settings["http_poll_seconds"], timeout=settings["trial_timeout_seconds"])
    polls = exchanges["poll"]
    observed = polls[-1]["received_ns"]
    last_pending = polls[-2]["started_ns"] if len(polls) > 1 else submitted["started_ns"]
    result["timings"].update(
        submission_ack_seconds=receipt(submitted),
        driver_seconds=(observed - submitted["started_ns"]) / 1e9,
        accepted_to_terminal_seconds=(observed - submitted["received_ns"]) / 1e9,
        terminal_observation_window_seconds=(observed - last_pending) / 1e9,
        driver_poll_roundtrip_seconds=sum(receipt(poll) for poll in polls),
    )
    result["upload_bytes"] = upload["source_bytes"]
    if status != "succeeded":
        return
    items = api.request("GET", accepted["status_url"] + "/artifacts")
    metadata = keep("metadata")
    if len(items) != len(OUTPUTS) or {item["task_id"]: item["output_name"] for item in items} != OUTPUTS:
        raise ValueError("The HTTP workflow did not publish the complete seven-task output set")
    downloads = scratch / "downloads"
    downloads.mkdir()
    for item in items:
        task = item["task_id"]
        received = api.request("GET", item["content_url"], download=downloads / task)
        keep("download", task_id=task)
        mime = "image/jpeg" if OUTPUTS[task] == "image" else "video/mp4"
        if received["bytes"] != item["size_bytes"] or received["content_type"] != mime:
            raise ValueError(f"Unexpected HTTP transfer for {task}")
    transfers = exchanges["download"]
    last = transfers[-1]["received_ns"]
    result["download_bytes"] = sum(row["bytes"] for row in transfers)
    result["timings"].update(
        http_metadata_seconds=receipt(metadata),
        http_download_seconds=(last - transfers[0]["started_ns"]) / 1e9,
        http_upload_to_download_seconds=(last - upload["started_ns"]) / 1e9,
    )


def _snapshot(database, trial, result):
    workflow_id = UUID(result["workflow_id"])
    lifecycle = workflow_measurements(database, workflow_id, worker_count=trial.workers)
    result.update(ledger_status=lifecycle["status"], lifecycle=lifecycle)
    result["timings"]["database_seconds"] = lifecycle["observed_db_makespan_seconds"]
    result["aggregate_occupancy"] = aggregate_occupancy(lifecycle, trial.workers)
    if trial.group == "primary" and lifecycle["status"] == "succeeded":
        makespan = lifecycle["observed_db_makespan_seconds"]
        # This rate describes outputs within one completed workflow.
        result["completed_tasks_per_engine_second"] = len(lifecycle["tasks"]) / makespan if makespan else None
    return lifecycle


def _owned_run(database, output, scratch, trial, source, tools, settings, result, *, postgres_pid, reference):
    mode = trial.mode
    trace = output / "traces"
    experiment_id = result["experiment_id"]
    env = dict(
        os.environ,
        MEDIAQUEUE_TELEMETRY_DIR=str(trace),
        MEDIAQUEUE_TELEMETRY_MODE=mode,
        MEDIAQUEUE_EXPERIMENT_ID=experiment_id,
        MEDIAQUEUE_TELEMETRY_IDLE_EVERY=str(settings["telemetry_idle_every"]),
        MEDIAQUEUE_TELEMETRY_MAX_BYTES=str(settings["telemetry_max_bytes"]),
        MEDIAQUEUE_FFMPEG=str(tools.ffmpeg),
        MEDIAQUEUE_FFPROBE=str(tools.ffprobe),
        MEDIAQUEUE_FFMPEG_TIMEOUT_SECONDS=str(tools.ffmpeg_timeout),
        MEDIAQUEUE_FFPROBE_TIMEOUT_SECONDS=str(tools.ffprobe_timeout),
    )
    sink = Recorder(trace, experiment_id=experiment_id, role="driver", mode=mode) if mode != "off" else None
    expected = {(os.getpid(), "driver")}
    try:
        with use_recorder(sink), span("benchmark.trial"), isolated_catalog(database) as (scoped, _):
            storage = ArtifactStorage(scratch / "managed")
            bind_artifact_storage(scoped, storage)
            api = trial.path == "http"
            source_id = None
            if api:
                with psycopg.connect(scoped) as conn:
                    for name in (
                        "001_create_jobs.sql",
                        "002_add_job_operation.sql",
                        "007_add_legacy_workflow_mappings.sql",
                    ):
                        conn.execute((ROOT / "db" / name).read_text())
            else:
                registered = perf_counter_ns()
                with source.open("rb") as stream:
                    source_id = register_source_artifact(scoped, storage, stream, VIDEO_TYPE)
                result["timings"]["source_registration_seconds"] = (perf_counter_ns() - registered) / 1e9

            owned = Services(output, env, scoped, storage)
            startup = perf_counter_ns()
            try:
                with services(owned, trial.workers, api=api, controls=settings):
                    result["timings"]["startup_seconds"] = (perf_counter_ns() - startup) / 1e9
                    expected.update(
                        (pid, "worker" if name.startswith("media-") else name) for name, pid in owned.roles.items()
                    )
                    observer = None
                    if trial.group == "resources":
                        roles = owned.roles | ({"postgresql": postgres_pid} if postgres_pid else {})
                        observer = ResourceObserver(
                            output / "resources.jsonl",
                            roles,
                            experiment_id=experiment_id,
                            interval=settings["resource_sleep_seconds"],
                        )
                    try:
                        with observer or nullcontext():
                            if api:
                                _http_run(owned.url, source, WORKLOADS[trial.profile], scratch, settings, owned, result)
                            else:
                                _engine_run(scoped, source_id, WORKLOADS[trial.profile], settings, owned, result)
                    finally:
                        if observer:
                            result["resources"] = observer.summary
            finally:
                result["clean_shutdown"] = owned.clean_shutdown
                result["descendant_inventory_available"] = owned.descendant_inventory_available
                if "workflow_id" in result:
                    _snapshot(scoped, trial, result)

            result["managed_logical_bytes"] = sum(
                item.stat().st_size for item in storage.root.rglob("*") if item.is_file()
            )
            if (
                reference
                and trial.profile == "moderate"
                and trial.workers == 1
                and trial.repetition == 1
                and (
                    trial.group in ("primary", "http")
                    and trial.phase == "measured"
                    and result.get("ledger_status") == "succeeded"
                )
            ):
                with use_recorder(None):
                    official = {
                        task: get_published_artifact(scoped, storage, UUID(result["workflow_id"]), task, name)
                        for task, name in OUTPUTS.items()
                    }
                    evidence = verify_media(tools, WORKLOADS[trial.profile], source, official, generated=True)
                    result["artifact_verification"] = evidence
                    result["reference_equivalence"] = equivalence(reference, evidence)
    finally:
        if sink is not None:
            sink.close()
        requests = {
            name: {row["request_id"] for row in rows} for name, rows in result.get("http_exchanges", {}).items()
        }
        quality, stages, http_stages = trial_measurements(
            trace,
            experiment_id,
            result.get("lifecycle", {}),
            requests=requests,
            expected_processes=expected,
            mode=mode,
        )
        result.update(telemetry=quality, stage_tasks=stages, stage_http=http_stages)


def _trial(database, output, trial, manifest, tools, registry, reference, postgres_pid):
    experiment_id, directory = start_trial(output, trial)
    result = {
        "schema_version": VERSION,
        "suite_id": manifest["suite_id"],
        "experiment_id": str(experiment_id),
        "trial": asdict(trial),
        "status": "failed",
        "started_at": _now(),
        "environment": conditions(),
        "timings": {},
        "run_path": str(directory.relative_to(output)),
        "source_sha256": manifest["fixtures"][trial.profile]["sha256"],
    }
    write_json(directory / "started.json", result)
    scratch = directory / "scratch"
    scratch.mkdir()
    profile = manifest["fixtures"][trial.profile]
    source = (output / profile["path"]).resolve()
    try:
        if trial.path in ("direct", "handler"):
            timing, artifacts = run_reference(
                trial.path,
                tools,
                source,
                WORKLOADS[trial.profile],
                scratch,
                registry=registry,
                commands=manifest["reference_commands"],
            )
            result.update(
                timings=timing, artifact_verification=artifacts, reference_equivalence=equivalence(reference, artifacts)
            )
        else:
            _owned_run(
                database,
                directory,
                scratch,
                trial,
                source,
                tools,
                manifest["controls"],
                result,
                postgres_pid=postgres_pid,
                reference=reference,
            )
            if result["ledger_status"] != "succeeded" or not result["clean_shutdown"]:
                raise RuntimeError("The workflow or service shutdown did not complete successfully")
        result["status"] = "succeeded"
        shutil.rmtree(scratch)
    except (KeyboardInterrupt, SystemExit):
        write_json(directory / "interrupted.json", result | {"status": "interrupted", "ended_at": _now()})
        raise
    except Exception as exc:
        # PostgreSQL errors can embed connection information. The catalog
        # snapshot, error type and owned-service logs are preserved separately.
        result["status"] = "failed"
        result["error"] = {
            "type": type(exc).__name__,
            "message": None if isinstance(exc, psycopg.Error) else str(exc)[:500],
        }
    result["ended_at"] = _now()
    finish_trial(output, trial, result)
    print(f'{trial.key} {result["status"]} {result.get("telemetry", {}).get("status", "reference")}', flush=True)


def _initialize(output, config, effective, tools):
    trials = trial_plan(config)
    profiles = sorted({trial.profile for trial in trials})
    fixture_dir = output / "fixtures"
    fixture_dir.mkdir(exist_ok=True)
    fixtures = {profile: fixture(fixture_dir, profile, tools) for profile in profiles}
    commands, evidence = {}, {}
    if "moderate" in fixtures:
        with TemporaryDirectory(prefix="reference-plan-", dir=output) as temporary, use_recorder(None):
            commands, evidence = capture_plan(
                tools, fixture_dir / "moderate.mp4", WORKLOADS["moderate"], Path(temporary)
            )
    return {
        "schema_version": VERSION,
        "suite_id": str(uuid4()),
        "research_configuration": "software-only",
        "created_at": _now(),
        "configuration": asdict(config),
        "controls": effective,
        "trials": [asdict(trial) for trial in trials],
        "fixtures": fixtures,
        "graphs": {profile: graph_definition(WORKLOADS[profile]) for profile in profiles},
        "reference_commands": commands,
        "serial_reference_verification": evidence,
        "cache_policy": "warm operating system and database server, fresh trial processes and managed files",
        "download_scope": "all seven official outputs, including intermediates",
    }


def _resume(output, effective, environment, tools):
    manifest = read_json(output / "manifest.json")
    previous = read_json(output / "environment.json")
    if manifest["controls"] != effective:
        raise ValueError("Effective benchmark controls differ from the original suite")
    for key in ("runtime_sources", "tools", "postgres", "dependencies", "python", "architecture", "logical_cpus"):
        if environment[key] != previous[key]:
            raise ValueError(f"Resume requires the original execution environment: {key} differs")
    for profile, expected in manifest["fixtures"].items():
        fixture(output / "fixtures", profile, tools, expected=expected)
    if manifest["reference_commands"]:
        # The executable argument lists must be derived from production code,
        # even when a user-editable manifest is being resumed.
        with TemporaryDirectory(prefix="reference-plan-", dir=output) as temporary, use_recorder(None):
            commands, evidence = capture_plan(
                tools, output / "fixtures" / "moderate.mp4", WORKLOADS["moderate"], Path(temporary)
            )
        if commands != manifest["reference_commands"]:
            raise ValueError("Resume reference commands differ from production")
        equivalence(manifest["serial_reference_verification"], evidence)
    write_json(output / f"resume-environment-{uuid4()}.json", environment)
    return manifest


def run(args, database):
    output = args.output_dir.resolve()
    tools = MediaTools.from_environment()
    effective = controls(tools) | {
        "http_submission_limits": asdict(submission_limits()),
        "http_max_upload_bytes": maximum_upload_bytes(),
    }
    with output_lock(output), use_recorder(None):
        manifest_path = output / "manifest.json"
        if manifest_path.exists() != args.resume:
            raise ValueError("Use a fresh output directory, or pass --resume for its existing manifest")
        environment = capture_environment(database, tools, postgres_pid=args.postgres_pid)
        if args.resume:
            manifest = _resume(output, effective, environment, tools)
        else:
            manifest = _initialize(
                output,
                Config(
                    groups=tuple(args.experiments),
                    profiles=tuple(args.profiles),
                    workers=tuple(args.workers),
                    warmups=args.warmups,
                    repetitions=args.repetitions,
                    resource_repetitions=args.resource_repetitions,
                    seed=args.seed,
                    smoke=args.smoke,
                ),
                effective,
                tools,
            )
            write_json(output / "environment.json", environment)
            write_json(manifest_path, manifest)
        registry = create_operations(tools)
        for trial in manifest_trials(manifest):
            if read_trial(output, trial, suite_id=manifest["suite_id"]) is None:
                _trial(
                    database,
                    output,
                    trial,
                    manifest,
                    tools,
                    registry,
                    manifest["serial_reference_verification"],
                    args.postgres_pid,
                )
        from .report import summarize

        summarize(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--experiments", nargs="+", choices=GROUPS, default=GROUPS)
    parser.add_argument("--profiles", nargs="+", choices=tuple(WORKLOADS), default=tuple(WORKLOADS))
    parser.add_argument("--workers", nargs="+", type=int, choices=WORKERS, default=WORKERS)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--resource-repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=703)
    parser.add_argument("--postgres-pid", type=int)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--smoke", action="store_true")
    mode.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    database = os.environ.get("MEDIAQUEUE_EXPERIMENT_DATABASE_URL")
    if not database:
        parser.error("Set MEDIAQUEUE_EXPERIMENT_DATABASE_URL to a dedicated local experiment catalog")

    def interrupt(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        run(args, database)
    except KeyboardInterrupt:
        parser.exit(130, "Benchmark interrupted. Completed trial records remain available for --resume.\n")
    except ValueError as exc:
        parser.error(str(exc))
    except psycopg.Error:
        parser.exit(1, "Could not access the dedicated PostgreSQL catalog. Verify the experiment connection.\n")


if __name__ == "__main__":
    main()
