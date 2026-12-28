import json
import os
import subprocess
import sys
from collections import Counter
from dataclasses import asdict
from types import SimpleNamespace
from uuid import uuid4

import pytest

from examples.benchmark.measurements import aggregate_occupancy, read_spans, trial_measurements
from examples.benchmark.plan import (
    Config,
    finish_trial,
    manifest_trials,
    output_lock,
    read_trial,
    start_trial,
    trial_plan,
    write_json,
)
from examples.benchmark.references import capture_plan, equivalence, graph_definition, run_reference
from examples.benchmark.report import statistics, summarize
from examples.benchmark.services import Services
from examples.media_workload import WORKLOADS, generate_source
from media.operations import create_operations
from telemetry import Recorder, span, use_recorder


def _manifest(config):
    return {
        "schema_version": 1,
        "suite_id": str(uuid4()),
        "research_configuration": "software-only",
        "configuration": asdict(config),
        "trials": [asdict(trial) for trial in trial_plan(config)],
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"workers": (3,)},
        {"workers": (1, 1)},
        {"profiles": ()},
        {"groups": ("unplanned",)},
        {"warmups": -1},
        {"repetitions": 0},
        {"resource_repetitions": 101},
    ],
)
def test_invalid_benchmark_configuration(changes):
    with pytest.raises(ValueError):
        Config(**changes)


def test_order_is_repeatable_interleaved_and_keeps_warmups_separate():
    config = Config()
    schedule = trial_plan(config)
    assert schedule == trial_plan(config)
    assert schedule != trial_plan(Config(seed=config.seed + 1))
    assert len(schedule) == len({trial.key for trial in schedule}) == 204
    assert [t.order for t in schedule] == list(range(1, 205))
    primary = [t for t in schedule if t.group == "primary"]
    assert Counter(trial.phase for trial in primary) == {"warmup": 18, "measured": 90}
    assert all(t.phase == "warmup" for t in primary[:18])
    assert len({(t.profile, t.workers) for t in primary[18:27]}) == 9
    manifest = _manifest(config)
    assert manifest_trials(json.loads(json.dumps(manifest))) == schedule
    manifest["trials"][0]["workers"] = 9
    with pytest.raises(ValueError, match="trial order"):
        manifest_trials(manifest)


def _save(tmp_path, manifest, trial, status, duration, *, telemetry="sealed"):
    experiment, _ = start_trial(tmp_path, trial)
    lifecycle = {"analysis": {"reason": "incomplete"}, "tasks": []}
    finish_trial(
        tmp_path,
        trial,
        {
            "schema_version": 1,
            "suite_id": manifest["suite_id"],
            "experiment_id": str(experiment),
            "trial": asdict(trial),
            "status": status,
            "timings": {"database_seconds": duration, "driver_seconds": duration},
            "lifecycle": lifecycle,
            "telemetry": {"status": telemetry},
        },
    )


def test_summary_keeps_failed_and_incomplete_trials_and_excludes_warmups(tmp_path):
    config = Config(groups=("primary",), profiles=("light",), workers=(1, 2), warmups=1, repetitions=2)
    manifest = _manifest(config)
    write_json(tmp_path / "manifest.json", manifest)
    planned = trial_plan(config)
    for trial in planned:
        if trial.phase == "warmup":
            _save(tmp_path, manifest, trial, "succeeded", 999)
        elif trial.repetition == 2 and trial.workers == 2:
            _save(tmp_path, manifest, trial, "failed", 0, telemetry="incomplete")
        else:
            _save(tmp_path, manifest, trial, "succeeded", 8 / trial.workers, telemetry="incomplete")
    assert len(summarize(tmp_path)) == 6
    results = {row["workers"]: row for row in json.loads((tmp_path / "summary.json").read_text())["configurations"]}
    assert results[1]["metrics"]["database_seconds"]["median"] == 8
    assert results[2]["metrics"]["database_seconds"]["n"] == 1
    assert results[2]["failed"] == 1 and results[2]["incomplete_telemetry"] == 2
    assert results[2]["database_seconds_median_speedup"] == 2
    assert len((tmp_path / "trials.jsonl").read_text().splitlines()) == 6
    assert statistics([1, 2, None, 3, 4]) == {
        "n": 4,
        "mean": 2.5,
        "median": 2.5,
        "sample_sd": pytest.approx(1.29099445),
        "min": 1,
        "max": 4,
        "q1": 1.75,
        "q3": 3.25,
        "iqr": 1.5,
    }
    assert statistics([None])["median"] is None
    assert aggregate_occupancy(
        {
            "observed_db_makespan_seconds": 10,
            "analysis": {"worker_busy_union_seconds": {"a": 9, "b": 7}},
        },
        4,
    ) == pytest.approx(0.4)


def test_interrupted_trial_has_a_new_experiment_and_results_are_immutable(tmp_path):
    config = Config(groups=("primary",), profiles=("light",), workers=(1,), warmups=0, repetitions=1)
    (trial,) = trial_plan(config)
    first, interrupted = start_trial(tmp_path, trial)
    write_json(interrupted / "started.json", {"experiment_id": first})
    assert read_trial(tmp_path, trial) is None
    second, resumed = start_trial(tmp_path, trial)
    assert second != first and resumed != interrupted and (interrupted / "started.json").is_file()
    result = {"schema_version": 1, "trial": asdict(trial), "experiment_id": str(second), "status": "succeeded"}
    finish_trial(tmp_path, trial, result)
    with pytest.raises(ValueError, match="already recorded"):
        finish_trial(tmp_path, trial, result | {"status": "failed"})
    assert read_trial(tmp_path, trial) == result
    with output_lock(tmp_path), pytest.raises(ValueError, match="already in use"):
        with output_lock(tmp_path):
            pytest.fail("A concurrent driver was admitted")


def test_sealed_trace_with_invalid_measurements_is_incomplete(tmp_path):
    experiment = uuid4()
    recorder = Recorder(tmp_path, experiment_id=experiment, role="driver")
    with use_recorder(recorder), span("benchmark.trial"):
        pass
    recorder.close()
    valid, quality = read_spans(tmp_path, experiment, {(os.getpid(), "driver")})
    assert len(valid) == 1 and quality["status"] == "sealed"
    wrong, quality = read_spans(tmp_path, uuid4())
    assert not wrong and quality["invalid_reasons"]["experiment_identity"] == 2
    record, seal = [json.loads(line) for line in recorder.path.read_text().splitlines()]
    record["duration_ns"] = -1
    recorder.path.write_text("\n".join(json.dumps(item) for item in (record, seal)) + "\n")
    valid, quality = read_spans(tmp_path, experiment)
    assert not valid and quality["status"] == "incomplete" and quality["files"][0]["sealed"]
    assert quality["invalid_reasons"]["span_timing"] == 1


def test_late_parent_binding_and_attempt_scope_leave_missing_stages_unknown(tmp_path):
    experiment, workflow, attempt = uuid4(), uuid4(), uuid4()
    recorder = Recorder(tmp_path, experiment_id=experiment)
    with use_recorder(recorder):
        with span("submission.transaction") as parent:
            with span("validation.structure"):
                pass
            parent.bind(workflow_id=workflow)
        with span("media.preflight"):
            with span("media.ffmpeg"):
                pass
        with span("api.artifact_lookup", workflow_id=workflow, artifact_id=None):
            pass
        with span(
            "worker.attempt",
            workflow_id=workflow,
            attempt_id=attempt,
            task_id="A",
            attempt_number=1,
            worker_id="worker-1",
            operation="media.compress",
        ):
            with span("media.ffmpeg"):
                pass
    recorder.close()
    data = {
        "workflow_id": workflow,
        "status": "succeeded",
        "tasks": [
            {
                "task_id": "A",
                "operation": "media.compress",
                "dependency_wait_seconds": 0.0,
                "contract_fingerprint": "fp",
                "contract_revision": "1",
                "attempts": [
                    {
                        "attempt_id": attempt,
                        "attempt_number": 1,
                        "worker_id": "worker-1",
                        "ready_queue_seconds": 0.25,
                        "status": "succeeded",
                    }
                ],
            }
        ],
    }
    quality, stages, _ = trial_measurements(tmp_path, experiment, data)
    assert quality["scoped_span_counts"]["validation.structure"] == 1
    assert quality["scoped_span_counts"]["media.ffmpeg"] == 1
    assert quality["scoped_span_counts"]["api.artifact_lookup"] == 1
    assert quality["invalid_records"] == 0
    assert quality["status"] == "incomplete" and not quality["missing_terminal_attempts"]
    assert stages[0]["seconds"]["dependency_wait"] == 0
    assert stages[0]["seconds"]["ffprobe"] is None
    disabled, stages, _ = trial_measurements(tmp_path, experiment, data, mode="off")
    assert disabled["status"] == "disabled" and stages[0]["seconds"]["ffmpeg"] is None


def test_service_cleanup_is_limited_to_owned_processes(tmp_path):
    owned = Services(tmp_path, dict(os.environ), "unused", SimpleNamespace(root=tmp_path))
    sentinel = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(50)"])
    try:
        owned.start("owned", "worker", ["-c", "import time; time.sleep(50)"])
        owned.stop(grace_seconds=5)
        assert owned.clean_shutdown and owned.processes["owned"][0].poll() is not None
        assert sentinel.poll() is None
    finally:
        sentinel.terminate()
        sentinel.wait(timeout=5)


def test_production_commands_and_serial_references_use_the_same_outputs(tmp_path, media_tools):
    source = tmp_path / "source.mp4"
    workload = WORKLOADS["light"]
    generate_source(media_tools, workload, source)
    planned, direct, standalone = (tmp_path / name for name in ("planned", "direct", "handler"))
    for directory in (planned, direct, standalone):
        directory.mkdir()
    commands, expected = capture_plan(media_tools, source, workload, planned)
    assert list(commands) == list("ABCDEFG")
    assert "libx264" in commands["D"] and "@output:A" in commands["D"]
    assert "@output:E" in commands["G"]
    assert graph_definition(workload)[-1]["control_dependencies"] == ["D"]
    registry = create_operations(media_tools)
    _, direct_outputs = run_reference(
        "direct", media_tools, source, workload, direct, registry=registry, commands=commands
    )
    _, handler_outputs = run_reference(
        "handler", media_tools, source, workload, standalone, registry=registry, commands=commands
    )
    assert expected["A"]["properties"]["size"] == [320, 180]
    for outputs in (direct_outputs, handler_outputs):
        assert all(check["matching_properties_and_markers"] for check in equivalence(expected, outputs).values())
