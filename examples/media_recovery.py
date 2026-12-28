"""Fault scenarios for the disposable media-workflow experiment."""

from time import monotonic

from artifact_storage import PreparedOutput, PreparedOutputs, published_key
from examples._media_worker import read_json, require
from examples.media_workload import digest
from media.probe import inspect_video
from telemetry import span
from workflow_artifacts import get_published_artifact, reconcile_artifact_storage
from workflow_engine import ClaimedTask, complete_artifact_task, get_workflow_status


def _attempt_a(exp):
    return next((row for row in exp.attempts() if row["task_id"] == "A" and row["attempt_number"] == 1), None)


def _active_encoder(exp):
    return next(((path, trace) for path, trace in exp.tool_traces()
                 if trace["task_id"] == "A" and trace["progress"] and trace["finished"] is None), None)


def _ledger_for_a(exp):
    return exp.rows(
        "SELECT artifact_id FROM workflow_published_artifacts WHERE workflow_id = %s AND task_id = 'A'", (exp.workflow,),
    )


def _abandon(exp):
    mode = exp.scenario
    require(exp.workload.width >= 1280 or mode != "encoding", "Use a sustained workload for the encoding termination experiment")
    victim = exp.start("victim", mode=mode, short_lease=True)
    old = exp.wait(lambda: _attempt_a(exp), "victim's claim")
    attempt_id = old["attempt_id"]
    details = {"worker_pid": victim.pid, "attempt_id": attempt_id, "mode": mode}
    if mode == "encoding":
        invocation, before = exp.wait(lambda: _active_encoder(exp), "real FFmpeg encoding frames for task A")
        require(before["attempt_id"] == str(attempt_id), "Observed subprocess belongs to a different attempt")
        details["active_encoder"] = before
    else:
        checkpoint = "prepared" if mode == "prepared" else "inserted"
        details["checkpoint"] = exp.wait(
            lambda: read_json(exp.trace / f"{checkpoint}-{attempt_id}.json"), checkpoint,
        )
        prepared_file = exp.storage.root / published_key(exp.workflow, attempt_id, "video")
        details["prepared_sha256"] = digest(prepared_file)
        details["prepared_media_seconds"] = inspect_video(exp.tools, prepared_file).duration
        if mode == "uncommitted":
            require(len(details["checkpoint"]["artifact_ids"]) == 1, "Transaction did not insert a publication row")

    require(not _ledger_for_a(exp) and exp.state()["D"] == "blocked", "Uncommitted output became visible")
    before_recovery = reconcile_artifact_storage(exp.db, exp.storage)
    require(all(item.attempt_id != attempt_id for item in before_recovery.attempt_orphans), "A running attempt was marked orphaned")
    details["active_is_not_orphan"] = True
    if mode == "encoding":
        require(not (invocation / "finished.json").exists(), "FFmpeg finished before worker termination")
    with span("experiment.worker_termination", workflow_id=exp.workflow, task_id="A",
              attempt_id=attempt_id, victim_pid=victim.pid):
        victim.kill()
        exp.killed.add("victim")
        require(victim.wait(timeout=5) < 0, "Victim did not terminate by signal")
    died = monotonic()
    if mode == "encoding":
        def advancing():
            after = read_json(invocation / "progress.json")
            if after["last"] > died and after["frames"] > before["progress"]["frames"]:
                return after
            return None

        try:
            details["frames_after_worker_death"] = exp.wait(advancing, "FFmpeg frame progress after worker death", timeout=8)
        finally:
            (invocation / "stop").touch()
        details["encoder_exit"] = exp.wait(lambda: read_json(invocation / "finished.json"), "supervisor to reap FFmpeg", timeout=8)
        require(details["encoder_exit"]["reason"] == "cancelled", "Expected to stop a still-running orphaned encode")

    last = _attempt_a(exp)
    require(not _ledger_for_a(exp) and exp.state()["D"] == "blocked", "Killed attempt published or released its dependent")
    exp.start("independent", subset="thumbnails", once=True)
    exp.wait_process("independent")
    require(exp.state()["C"] == "succeeded" and exp.state()["D"] == "blocked", "Independent branch failed to advance during recovery")

    def expired():
        row = _attempt_a(exp)
        return row if row["status"] == "expired" and exp.state()["A"] == "queued" else None

    old = exp.wait(expired, "independent recovery to expire and requeue task A", timeout=12)
    require(old["heartbeat_at"] == last["heartbeat_at"], "Heartbeat advanced after worker death")
    require(old["finished_at"] >= old["lease_expires_at"], "Recovery preceded natural lease expiration")
    details.update({
        "heartbeat_stopped": True, "last_heartbeat_at": old["heartbeat_at"], "lease_expires_at": old["lease_expires_at"],
        "expired_at": old["finished_at"], "lease_detection_seconds": (old["finished_at"] - old["lease_expires_at"]).total_seconds(),
        "observed_requeued": True, "independent_C_succeeded": True,
    })
    exp.details["recovery"] = details
    exp.start_pool(exp.workers, prefix="replacement")


def finalize_recovery(exp):
    """Inspect stale output and quarantine the abandoned attempt with writers stopped."""
    details = exp.details["recovery"]
    abandoned = details["attempt_id"]
    retry = [row for row in exp.attempts() if row["task_id"] == "A" and row["attempt_number"] == 2]
    require(len(retry) == 1 and retry[0]["status"] == "succeeded", "Replacement attempt did not succeed")
    replacement = retry[0]
    official = get_published_artifact(exp.db, exp.storage, exp.workflow, "A", "video")
    require(official is not None and official.storage_key == published_key(exp.workflow, replacement["attempt_id"], "video"),
            "Official artifact did not come from the fresh attempt")
    stage = exp.storage.existing_attempt_directory("staging", exp.workflow, abandoned)
    new_stage = exp.storage.existing_attempt_directory("staging", exp.workflow, replacement["attempt_id"])
    require(stage is not None and new_stage is not None and stage != new_stage, "Attempt staging was not isolated")
    old_video = stage / "video"
    details["abandoned_staging_bytes"] = old_video.stat().st_size
    details["abandoned_staging_sha256"] = digest(old_video)
    require(details["abandoned_staging_bytes"] > 0, "Expected staged media from the abandoned attempt")
    official_sha256 = digest(official.path)
    with old_video.open("ab") as output:
        output.write(b"MediaQueue verification changed abandoned staging only\n")
    require(digest(official.path) == official_sha256 and official.path.stat().st_size == official.size_bytes,
            "Changing stale staging also changed the official artifact")
    details.update({
        "replacement_attempt_id": replacement["attempt_id"], "replacement_staging_key": str(new_stage.relative_to(exp.storage.root)),
        "official_artifact_id": official.artifact_id, "official_sha256": official_sha256,
        "requeue_to_claim_seconds": (replacement["started_at"] - _attempt_a(exp)["finished_at"]).total_seconds(),
    })

    offline = reconcile_artifact_storage(exp.db, exp.storage)
    candidates = [item for item in offline.attempt_orphans if item.workflow_id == exp.workflow and item.attempt_id == abandoned]
    expected = {"staging"} if exp.scenario == "encoding" else {"staging", "published"}
    require({item.area for item in candidates} == expected and all(item.attempt_status == "expired" for item in candidates),
            "Reconciliation did not classify abandoned attempt files")
    if "published" in expected:
        old_copy = exp.storage.root / published_key(exp.workflow, abandoned, "video")
        require(digest(old_copy) == details["prepared_sha256"], "Abandoned preparation copy was modified")
        claimed = ClaimedTask(exp.workflow, "A", "media.compress", abandoned, 1, "victim")
        prepared = PreparedOutputs(exp.workflow, "A", abandoned, (PreparedOutput("video", old_copy.stat().st_size),))
        require(not complete_artifact_task(exp.db, exp.storage, claimed, prepared), "Stale attempt published during replay")
        details["stale_completion_rejected"] = True
    if exp.scenario == "uncommitted":
        require(str(official.artifact_id) not in details["checkpoint"]["artifact_ids"], "Rolled-back row became authoritative")

    quarantine = exp.scratch / "quarantine"
    quarantine.mkdir()
    for item in candidates:
        item.path.rename(quarantine / f"{item.area}-{abandoned}")
    moved_source = quarantine / "source-probe"
    exp.source.rename(moved_source)
    try:
        missing = reconcile_artifact_storage(exp.db, exp.storage)
        require(len(missing.sources) == 1 and missing.sources[0].status == "missing", "Missing registered file was not detected")
    finally:
        moved_source.rename(exp.source)
    details["quarantined_areas"] = sorted(expected)
    details["missing_registered_source_detected_and_restored"] = True
    require(digest(official.path) == official_sha256 and exp.source.exists(), "Offline quarantine affected official storage")


def _graceful(exp):
    worker = exp.start("draining", mode="graceful")
    _, encoding = exp.wait(lambda: _active_encoder(exp), "active encoding before SIGTERM")
    signalled = monotonic()
    worker.terminate()
    exp.details["graceful"] = {"worker_pid": worker.pid, "encoder": encoding, "signal_at": signalled}
    old = _attempt_a(exp)
    prepared = exp.wait(lambda: read_json(exp.trace / f"prepared-{old['attempt_id']}.json"), "prepared output during shutdown")
    # The real CLI signal handler has already run. Wait for another database renewal while the outcome is held.
    beat = _attempt_a(exp)["heartbeat_at"]
    renewed = exp.wait(lambda: row if (row := _attempt_a(exp))["heartbeat_at"] > beat else None,
                       "heartbeat after SIGTERM and preparation", timeout=6)
    require(exp.state()["A"] == "running", "Active task exited without completing")
    exp.release("publication")
    exp.wait_process("draining")
    states = exp.state()
    require(states["A"] == "succeeded" and states["B"] == states["C"] == "queued"
            and len(exp.attempts()) == 1, "Graceful worker did not drain exactly the current claim")
    exp.details["graceful"].update({"prepared": prepared, "later_heartbeat_at": renewed["heartbeat_at"],
                                    "states_at_exit": states})
    exp.start_pool(exp.workers, prefix="drained-replacement")


def run_scenario(exp):
    if exp.scenario in ("encoding", "prepared", "uncommitted"):
        _abandon(exp)
    elif exp.scenario == "graceful":
        _graceful(exp)
    else:
        split = exp.workers == 4 and "unavailable_to_thumbnails" in exp.details
        exp.start_pool(exp.workers, mode=exp.scenario, split=split)
        if read_json(exp.scratch / "scope.json")["synchronize_encoders"]:
            exp.wait(lambda: all((exp.scratch / f"encoder-ready-{task}").exists() for task in "AB"), "both encoders ready")
            exp.release("encoders")
        if exp.scenario == "control":
            exp.wait(lambda: exp.state()["E"] == "succeeded", "official E while D is held")
            states = exp.state()
            require(states["D"] in ("queued", "running", "blocked") and states["G"] == "blocked",
                    "Control-only dependency failed to gate G")
            exp.details["while_D_unfinished"] = states
            exp.release("D")
        elif exp.scenario == "permanent":
            exp.wait(lambda: exp.state()["D"] == "failed", "permanent trim failure")
            states = exp.state()
            require(states["F"] == states["G"] == "skipped" and states["E"] != "succeeded", "Wrong propagation of D failure")
            require(get_workflow_status(exp.db, exp.workflow).value == "running", "Workflow failed before independent work finished")
            require(not any(row["task_id"] in ("F", "G") for row in exp.attempts()), "Skipped tasks consumed attempts")
            failed = next(row for row in exp.attempts() if row["task_id"] == "D")
            require(failed["failure_kind"] == "permanent", "Trim failure was not permanent")
            exp.details["after_permanent_failure"] = {"states": states, "workflow_status": "running", "attempt": failed}
            exp.release("E")
