"""Run independent MediaQueue workers against a disposable media-workflow catalog."""

import argparse
import json
import os
import platform
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import asdict, replace
from itertools import combinations
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from artifact_storage import ArtifactStorage, source_key
from examples._media_worker import EXPERIMENT_DATABASES, SCHEMA_PREFIX, check_catalog, read_json, require, write_json
from examples.media_workload import OUTPUTS, UPSTREAM, WORKLOADS, digest, generate_source, parallel_specs, verify_media, video_properties
from media.operations import CONTRACTS, VIDEO_TYPE
from media.probe import inspect_video
from media.tools import MediaTools
from workflow_artifacts import bind_artifact_storage, get_published_artifact, reconcile_artifact_storage, register_source_artifact
from workflow_engine import get_workflow_status
from workflow_store import save_artifact_workflow


ROOT = Path(__file__).resolve().parents[1]
REGISTRY = "examples._media_worker:observed_operations"
SCENARIOS = ("parallel", "control", "encoding", "prepared", "uncommitted", "graceful", "permanent")


def wait_for(read, description, *, timeout=45):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if result := read():
            return result
        sleep(0.05)
    raise TimeoutError(f"Timed out waiting for {description}")


@contextmanager
def isolated_catalog(base_db, *, lifecycle=True):
    schema = SCHEMA_PREFIX + uuid4().hex
    database = make_conninfo(base_db, connect_timeout=5, options="-c statement_timeout=12000")
    scoped = make_conninfo(database, options=f"-c search_path={schema} -c statement_timeout=12000")
    with psycopg.connect(database) as conn:
        if conn.info.dbname not in EXPERIMENT_DATABASES or not (
            conn.info.host.startswith("/") or conn.info.host in {"localhost", "127.0.0.1", "::1"}
        ):
            raise ValueError("Use a dedicated local mediaqueue_experiments or mediaqueue_test database")
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        with psycopg.connect(scoped) as conn:
            for migration in sorted((ROOT / "db").glob("00[3-6]_*.sql")):
                conn.execute(migration.read_text())
            if lifecycle:
                conn.execute((ROOT / "db/008_observe_workflow_lifecycle.sql").read_text())
        yield scoped, schema
    finally:
        with psycopg.connect(database) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


class Experiment:
    def __init__(self, db, schema, scratch, workload, *, source=None, scenario="parallel", workers=2, synchronize=False):
        self.db, self.schema, self.scratch, self.workload = db, schema, scratch, workload
        self.scenario, self.workers = scenario, workers
        self.trace = scratch / "trace"
        self.trace.mkdir()
        self.storage = ArtifactStorage(scratch / "artifacts")
        namespace = bind_artifact_storage(db, self.storage)
        require(check_catalog(db, scratch, schema) == namespace, "Experiment isolation check failed")
        write_json(scratch / "scope.json", {"schema": schema, "namespace": namespace, "synchronize_encoders": synchronize})
        self.tools = MediaTools.from_environment()
        self.environment = self.tools.check_environment()
        self.generated = source is None
        if self.generated:
            source = scratch / "fixture"
            generate_source(self.tools, workload, source)
        video = inspect_video(self.tools, source)
        require((video.video.width, video.video.height, video.video.average_rate) == (
            workload.width, workload.height, workload.fps,
        ) and abs(video.duration - workload.seconds) <= video.duration_tolerance, "Source must match the selected workload")
        self.source_bytes = source.stat().st_size
        with source.open("rb") as stream:
            self.source_id = register_source_artifact(db, self.storage, stream, VIDEO_TYPE)
        self.source_key = source_key(self.source_id)
        self.source = self.storage.resolve(self.source_key, self.source_bytes)
        self.source_properties = video_properties(video)
        self.specs = parallel_specs(self.source_id, workload, invalid_trim=scenario == "permanent")
        self.workflow = save_artifact_workflow(db, self.specs, CONTRACTS, max_attempts=2)
        self.processes = {}
        self.killed = set()
        self.details = {}

    def rows(self, query, parameters=()):
        with psycopg.connect(self.db, row_factory=dict_row) as conn:
            return conn.execute(query, parameters).fetchall()

    def state(self):
        return {row["task_id"]: row["status"] for row in self.rows(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s ORDER BY position", (self.workflow,),
        )}

    def attempts(self):
        return self.rows("""
            SELECT task_id, attempt_id, attempt_number, worker_id, status, failure_kind,
                   started_at, heartbeat_at, lease_expires_at, finished_at,
                   EXTRACT(EPOCH FROM finished_at - started_at)::float8 AS seconds
            FROM workflow_task_attempts WHERE workflow_id = %s ORDER BY task_id, attempt_number
        """, (self.workflow,))

    def start(self, name, *, mode="normal", subset="all", once=False, short_lease=False, command="worker"):
        env = os.environ | {
            "DATABASE_URL": self.db, "MEDIAQUEUE_EXPERIMENT_DIR": str(self.scratch), "MEDIAQUEUE_EXPERIMENT_WORKER": name,
            "MEDIAQUEUE_EXPERIMENT_MODE": mode, "MEDIAQUEUE_EXPERIMENT_SUBSET": subset,
            "MEDIAQUEUE_TELEMETRY_ROLE": "recovery" if command == "recover" else "worker",
        }
        args = [sys.executable, "-m", "workflow_cli", command]
        if command in ("worker", "unavailable"):
            args.extend(("--queue", "artifact", "--registry", REGISTRY))
        if command != "unavailable":
            args.extend(("--poll-seconds", "0.10"))
            if once:
                args.append("--once")
        if command == "worker":
            args.extend(("--storage-root", str(self.storage.root), "--worker-id", name,
                         "--lease-seconds", "3" if short_lease else "30", "--heartbeat-seconds", "0.20"))
        log = self.trace / f"{name}.log"
        with log.open("w") as stderr, (self.trace / f"{name}.stdout").open("w") as stdout:
            process = subprocess.Popen(args, cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        self.processes[name] = process, log
        return process

    def wait_process(self, name, *, timeout=55):
        process, log = self.processes[name]
        require(process.wait(timeout=timeout) == 0, f"{name} failed:\n{log.read_text()[-3000:]}")

    def start_pool(self, count, *, mode="normal", prefix="worker", split=False):
        names = [f"{prefix}-{index + 1}" for index in range(count)]
        for index, name in enumerate(names):
            subset = ("encoders" if index != count - 1 else "thumbnails") if split else "all"
            self.start(name, mode=mode, subset=subset)
        self.wait(lambda: all("Starting workflow worker" in self.processes[name][1].read_text() for name in names),
                  "worker CLI signal handlers to be installed")

    def wait(self, read, description, *, timeout=45):
        def check():
            for name, (process, log) in self.processes.items():
                if name not in self.killed and process.poll() not in (None, 0):
                    raise RuntimeError(f"{name} exited while waiting for {description}:\n{log.read_text()[-3000:]}")
            return read()

        return wait_for(check, description, timeout=timeout)

    def terminal(self):
        def result():
            status = get_workflow_status(self.db, self.workflow).value
            return status if status in ("failed", "succeeded") else None
        return self.wait(result, "terminal workflow", timeout=300)

    def tool_traces(self):
        for invocation in self.trace.glob("tool-*"):
            request = read_json(invocation / "request.json")
            if request and request["encode"]:
                yield invocation, {
                    **{key: request[key] for key in ("workflow_id", "task_id", "attempt_id", "worker_id", "worker_pid")},
                    "started": read_json(invocation / "started.json"),
                    "progress": read_json(invocation / "progress.json"),
                    "finished": read_json(invocation / "finished.json"),
                }

    def release(self, name):
        (self.scratch / f"release-{name}").touch()

    def stop(self, *, cancel=False):
        # All worker and recovery signals use live objects returned by Popen.
        if cancel:
            (self.scratch / "cancel").touch()
        for process, _ in self.processes.values():
            if process.poll() is None:
                process.terminate()
        shutdown_deadline = monotonic() + 12
        for process, _ in self.processes.values():
            try:
                process.wait(timeout=max(0, shutdown_deadline - monotonic()))
            except subprocess.TimeoutExpired:
                (self.scratch / "cancel").touch()
                process.kill()
                process.wait(timeout=5)

        def reaped():
            return all((invocation / "finished.json").exists()
                       for invocation in self.trace.glob("tool-*") if (invocation / "supervising").exists())

        wait_for(reaped, "all supervised media subprocesses to be reaped", timeout=8)
        if not cancel:
            for name, (process, log) in self.processes.items():
                require(name in self.killed or process.returncode == 0, f"{name} stopped with errors:\n{log.read_text()[-3000:]}")

    def verify_initial(self):
        require(self.state() == dict.fromkeys("ABC", "queued") | dict.fromkeys("DEFG", "blocked"), "Wrong initial task states")
        edges = self.rows(
            "SELECT task_id, prerequisite_task_id, is_control FROM workflow_dependencies WHERE workflow_id = %s",
            (self.workflow,),
        )
        actual = {(row["task_id"], row["prerequisite_task_id"], row["is_control"]) for row in edges}
        expected = {(task, parent, False) for task, parent in UPSTREAM.items()} | {("G", "D", True)}
        require(actual == expected, f"Wrong data or control edges: {actual}")
        self.details["edges"] = sorted(actual)

    def verify_final(self, status, elapsed):
        states = self.state()
        artifact_rows = self.rows("""
            SELECT task_id, attempt_id, artifact_id, output_name FROM workflow_published_artifacts WHERE workflow_id = %s
        """, (self.workflow,))
        artifacts = {}
        attempts = self.attempts()
        successes = {row["task_id"]: row for row in attempts if row["status"] == "succeeded"}
        expected = set("ABCE") if self.scenario == "permanent" else set(OUTPUTS)
        require(set(successes) == expected and len(artifact_rows) == len(expected), "Expected one successful publication per task")
        for row in artifact_rows:
            task = row["task_id"]
            require(row["attempt_id"] == successes[task]["attempt_id"] and row["output_name"] == OUTPUTS[task],
                    f"Ledger owner or output name is wrong for {task}")
            artifact = get_published_artifact(self.db, self.storage, self.workflow, task, OUTPUTS[task])
            require(artifact is not None and artifact.artifact_id == row["artifact_id"], f"Official output for {task} is unavailable")
            artifacts[task] = artifact
            handler = read_json(self.trace / f"handler-{row['attempt_id']}.json")
            parent = UPSTREAM.get(task)
            source = get_published_artifact(self.db, self.storage, self.workflow, parent, "video") if parent else None
            expected_input = {"id": str(source.artifact_id), "key": source.storage_key, "path": str(source.path)} if source else {
                "id": str(self.source_id), "key": self.source_key, "path": str(self.source),
            }
            require(handler["inputs"] == {"video": expected_input}, f"{task} did not consume the expected official input")
            row["handler"] = handler
            row["preparation"] = read_json(self.trace / f"prepared-{row['attempt_id']}.json")
        verified = verify_media(self.tools, self.workload, self.source, artifacts, generated=self.generated)
        reconciliation = reconcile_artifact_storage(self.db, self.storage)
        require([row.status for row in reconciliation.sources] == ["registered"]
                and {row.status for row in reconciliation.published} == {"published"}, "Unexpected reconciliation findings")
        encodes = [trace for _, trace in self.tool_traces()]
        overlaps = []
        for left, right in combinations(encodes, 2):
            if left["worker_pid"] == right["worker_pid"] or not left["progress"] or not right["progress"]:
                continue
            seconds = min(left["progress"]["last"], right["progress"]["last"]) - max(
                left["progress"]["first"], right["progress"]["first"],
            )
            if seconds > 0:
                overlaps.append({"tasks": [left["task_id"], right["task_id"]],
                                 "pids": [left["started"]["pid"], right["started"]["pid"]], "seconds": seconds})
        if self.scenario == "control" or (self.scenario == "parallel" and self.workers > 1):
            require(any(set(item["tasks"]) == {"A", "B"} for item in overlaps), f"No overlapping A/B frame progress: {encodes}")
        return {
            "workflow_id": self.workflow, "scenario": self.scenario, "status": status, "task_states": states,
            "machine": {"platform": platform.platform(), "cpus": os.cpu_count(), "python": platform.python_version()},
            "ffmpeg": self.environment.ffmpeg_version, "ffprobe": self.environment.ffprobe_version,
            "workload": asdict(self.workload), "configured_workers": self.workers,
            "processes": {name: {"pid": proc.pid, "exit_code": proc.returncode} for name, (proc, _) in self.processes.items()},
            "source": {"id": self.source_id, "key": self.source_key, "bytes": self.source_bytes,
                       "sha256": digest(self.source), "properties": self.source_properties},
            "parameters": {spec.task_id: spec.parameter_data() for spec in self.specs},
            "attempts": attempts, "retry_count": sum(row["attempt_number"] > 1 for row in attempts),
            "workflow_wall_seconds": elapsed,
            "attempt_span_seconds": (max(row["finished_at"] for row in attempts) - min(row["started_at"] for row in attempts)).total_seconds(),
            "artifacts": {row["task_id"]: dict(verified[row["task_id"]], **row) for row in artifact_rows},
            "encoders": encodes, "encoding_overlap": overlaps, "reconciliation": asdict(reconciliation),
            **self.details,
        }


def run_experiment(database, workload, *, workers=2, scenario="parallel", source=None, synchronize=False, capabilities=False):
    from examples.media_recovery import finalize_recovery, run_scenario

    with isolated_catalog(database) as (db, schema), TemporaryDirectory(prefix="mediaqueue-exp-") as path:
        experiment = Experiment(db, schema, Path(path), workload, source=source, scenario=scenario,
                                workers=workers, synchronize=synchronize)
        try:
            experiment.verify_initial()
            if capabilities:
                verify_capabilities(experiment)
            started = monotonic()
            experiment.start("recovery", command="recover")
            run_scenario(experiment)
            status = experiment.terminal()
            elapsed = monotonic() - started
            require(status == ("failed" if scenario == "permanent" else "succeeded"), f"Unexpected terminal status: {status}")
            experiment.stop()
            if scenario in ("encoding", "prepared", "uncommitted"):
                finalize_recovery(experiment)
            return experiment.verify_final(status, elapsed)
        except BaseException as failure:
            try:
                experiment.stop(cancel=True)
            except Exception as cleanup:
                failure.add_note(f"Experiment cleanup failed: {cleanup}")
            for path in experiment.trace.glob("*.log"):
                failure.add_note(f"{path.name}:\n{path.read_text()[-1800:]}")
            raise


def verify_capabilities(experiment):
    experiment.start("diagnostic", subset="thumbnails", command="unavailable")
    experiment.wait_process("diagnostic")
    findings = json.loads((experiment.trace / "diagnostic.stdout").read_text())
    expected = CONTRACTS["media.compress"]
    require({(row["task_id"], row["contract_revision"], row["contract_fingerprint"]) for row in findings}
            == {("A", expected.revision, expected.fingerprint), ("B", expected.revision, expected.fingerprint)},
            "Capability diagnostic did not show the expected pinned encoders")
    experiment.start("incompatible", subset="incompatible", once=True)
    experiment.wait_process("incompatible")
    require(not experiment.attempts(), "Incompatible worker consumed an attempt")
    experiment.details["unavailable_to_thumbnails"] = findings


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workload", choices=WORKLOADS, default="moderate")
    parser.add_argument("--workers", type=int, choices=(1, 2, 4), default=2)
    parser.add_argument("--scenario", choices=SCENARIOS, default="parallel")
    parser.add_argument("--source", type=Path)
    parser.add_argument("--representative-seconds", type=int, choices=(60, 90, 120), default=60)
    parser.add_argument("--report", type=Path, help="Write the experiment report to a new local JSON file")
    parser.add_argument("--capabilities", action="store_true", help="Check CLI diagnostics and run a split registry pool with four workers")
    args = parser.parse_args(argv)
    database = os.getenv("MEDIAQUEUE_EXPERIMENT_DATABASE_URL")
    if not database:
        parser.error("Set MEDIAQUEUE_EXPERIMENT_DATABASE_URL to a dedicated local database")
    if args.workers == 1 and args.scenario in ("control", "permanent"):
        parser.error("This experiment holds one branch while another worker advances")
    if args.report is not None and args.report.exists():
        parser.error("Choose a new report path")
    workload = WORKLOADS[args.workload]
    if args.workload == "representative":
        workload = replace(workload, seconds=args.representative_seconds)
    if args.workload == "light" and args.scenario in ("encoding", "graceful"):
        parser.error("Select a moderate or representative workload for encoding-time signals")
    report = run_experiment(database, workload, workers=args.workers, scenario=args.scenario, source=args.source,
                            synchronize=args.workload == "light" and args.workers > 1 and args.scenario in ("parallel", "control"),
                            capabilities=args.capabilities)
    serialized = json.dumps(report, default=str, indent=2)
    if args.report:
        with args.report.open("x") as stream:
            stream.write(serialized + "\n")
    else:
        print(serialized)


if __name__ == "__main__":
    main()
