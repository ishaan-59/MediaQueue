import os
from pathlib import Path

import pytest

from examples.media_workload import WORKLOADS
from examples.parallel_media_workflow import Experiment, isolated_catalog, run_experiment
from media.operations import CONTRACTS


def test_parallel_media_cli_workers_verify_control_gate_and_isolate_catalogs(media_experiment_database, tmp_path):
    workload = WORKLOADS["light"]
    with isolated_catalog(media_experiment_database) as (db, schema):
        unrelated = Experiment(db, schema, tmp_path, workload)
        report = run_experiment(media_experiment_database, workload, scenario="control",
                                workers=2, synchronize=True, capabilities=True)
        assert unrelated.workflow != report["workflow_id"]
        assert unrelated.state() == dict.fromkeys("ABC", "queued") | dict.fromkeys("DEFG", "blocked")
        assert not unrelated.attempts()

    assert report["status"] == "succeeded"
    assert report["while_D_unfinished"]["E"] == "succeeded"
    assert report["while_D_unfinished"]["G"] == "blocked"
    inputs = report["artifacts"]["G"]["handler"]["inputs"]
    assert set(inputs) == {"video"}
    assert inputs["video"]["id"] == report["artifacts"]["E"]["id"]
    assert Path(inputs["video"]["path"]).parts[-4:] == tuple(report["artifacts"]["E"]["key"].split("/"))
    assert report["artifacts"]["F"]["markers"][0]["color"] == "lime"
    assert report["artifacts"]["G"]["markers"][0]["color"] == "blue"
    assert {finding["task_id"] for finding in report["unavailable_to_thumbnails"]} == {"A", "B"}
    assert {finding["contract_fingerprint"] for finding in report["unavailable_to_thumbnails"]} == {
        CONTRACTS["media.compress"].fingerprint,
    }
    pair = next(item for item in report["encoding_overlap"] if set(item["tasks"]) == {"A", "B"})
    assert pair["seconds"] > 0 and len(set(pair["pids"])) == 2
    assert all(attempt["attempt_number"] == 1 for attempt in report["attempts"])


def test_parallel_media_failure_skips_data_and_control_descendants_only(media_experiment_database):
    report = run_experiment(media_experiment_database, WORKLOADS["light"], scenario="permanent", workers=2)
    assert report["status"] == "failed"
    assert report["after_permanent_failure"]["workflow_status"] == "running"
    assert report["after_permanent_failure"]["attempt"]["failure_kind"] == "permanent"
    assert report["task_states"]["F"] == report["task_states"]["G"] == "skipped"
    assert {attempt["task_id"] for attempt in report["attempts"]} == set("ABCDE")
    assert set(report["artifacts"]) == set("ABCE")
    assert report["artifacts"]["E"]["markers"][1]["color"] == "blue"


@pytest.mark.skipif(os.getenv("MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS") != "1", reason="Opt-in moderate media workload and four worker processes")
def test_four_specialized_workers_publish_two_resolutions(media_experiment_database):
    report = run_experiment(media_experiment_database, WORKLOADS["moderate"], workers=4, capabilities=True)
    assert report["status"] == "succeeded"
    assert report["artifacts"]["A"]["properties"]["size"] == [1280, 720]
    assert report["artifacts"]["B"]["properties"]["size"] == [854, 480]
    attempts = {item["task_id"]: item for item in report["attempts"]}
    assert {attempts[task]["worker_id"] for task in "CFG"} == {"worker-4"}
    assert all(attempts[task]["worker_id"] != "worker-4" for task in "ABDE")
    assert len({attempts[task]["worker_id"] for task in "AB"}) == 2
