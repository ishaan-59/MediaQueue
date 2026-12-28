import os
import signal
import subprocess
import sys

import pytest

from examples._media_worker import read_json, write_json
from examples.media_workload import WORKLOADS
from examples.parallel_media_workflow import run_experiment, wait_for


heavy = pytest.mark.skipif(
    os.getenv("MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS") != "1", reason="Opt-in real-process media faults and elapsed lease recovery",
)


def test_experiment_cancellation_reaps_owned_tool_even_after_an_assertion(tmp_path):
    tool = tmp_path / "trace" / "tool-test"
    tool.mkdir(parents=True)
    write_json(tool / "request.json", {
        "executable": sys.executable, "arguments": ["-c", "import time; time.sleep(60)"],
        "encode": False, "timeout": 10,
    })
    with subprocess.Popen([sys.executable, "-m", "examples._media_worker", str(tool)], start_new_session=True) as supervisor:
        try:
            with pytest.raises(AssertionError, match="experiment assertion"):
                started = wait_for(lambda: read_json(tool / "started.json"), "owned subprocess", timeout=5)
                assert started["supervisor_pid"] == supervisor.pid
                raise AssertionError("experiment assertion")
        finally:
            (tmp_path / "cancel").touch()
            try:
                supervisor.wait(timeout=5)
            except subprocess.TimeoutExpired:
                # The owned, unreaped supervisor is still the session-group leader.
                os.killpg(supervisor.pid, signal.SIGKILL)
                supervisor.wait(timeout=5)
                raise
        finish = read_json(tool / "finished.json")
        assert finish["reason"] == "cancelled" and finish["returncode"] == -signal.SIGKILL


@heavy
@pytest.mark.parametrize("scenario", ["encoding", "prepared", "uncommitted"])
def test_abrupt_media_fault_recovers_without_duplicate_publications(media_experiment_database, scenario):
    workload = WORKLOADS["moderate" if scenario == "encoding" else "light"]
    report = run_experiment(media_experiment_database, workload, scenario=scenario, workers=2)
    assert report["status"] == "succeeded" and report["retry_count"] == 1
    first, replacement = [attempt for attempt in report["attempts"] if attempt["task_id"] == "A"]
    assert (first["attempt_number"], first["status"], first["failure_kind"]) == (1, "expired", "lease_expired")
    assert first["finished_at"] >= first["lease_expires_at"]
    assert replacement["attempt_id"] != first["attempt_id"]
    assert report["artifacts"]["A"]["attempt_id"] == replacement["attempt_id"]
    assert report["artifacts"]["D"]["handler"]["inputs"]["video"]["id"] == report["artifacts"]["A"]["id"]
    recovery = report["recovery"]
    assert recovery["independent_C_succeeded"] and recovery["missing_registered_source_detected_and_restored"]
    assert recovery["official_sha256"] == report["artifacts"]["A"]["sha256"]
    assert report["processes"]["victim"]["exit_code"] == -signal.SIGKILL
    if scenario == "encoding":
        assert recovery["encoder_exit"]["reason"] == "cancelled"
        assert recovery["frames_after_worker_death"]["frames"] > recovery["active_encoder"]["progress"]["frames"]
        assert recovery["quarantined_areas"] == ["staging"]
    else:
        assert recovery["quarantined_areas"] == ["published", "staging"]
        assert recovery["stale_completion_rejected"]
        if scenario == "uncommitted":
            assert recovery["checkpoint"]["artifact_ids"] != [report["artifacts"]["A"]["id"]]


@heavy
def test_cli_sigterm_finishes_current_media_task_and_releases_worker(media_experiment_database):
    report = run_experiment(media_experiment_database, WORKLOADS["moderate"], scenario="graceful", workers=2)
    assert report["status"] == "succeeded" and report["retry_count"] == 0
    assert report["processes"]["draining"]["exit_code"] == 0
    draining = [item for item in report["attempts"] if item["worker_id"] == "draining"]
    assert [item["task_id"] for item in draining] == ["A"]
    assert report["graceful"]["later_heartbeat_at"] > draining[0]["started_at"]
    assert report["graceful"]["states_at_exit"]["B"] == report["graceful"]["states_at_exit"]["C"] == "queued"
