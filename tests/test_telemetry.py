import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from stat import S_IMODE
from threading import Barrier, Event
from uuid import uuid4

import pytest

import telemetry
from api.telemetry import TimingMiddleware
from telemetry import Recorder, span, transaction, use_recorder


def _collect(sink):
    sink.close()
    return [json.loads(line) for line in sink.path.read_text().splitlines()]


def test_monotonic_spans_nest_and_preserve_exception(monkeypatch, tmp_path):
    samples = iter((100, 120, 160, 210))
    monkeypatch.setattr(telemetry, "perf_counter_ns", lambda: next(samples))
    sink = Recorder(tmp_path, mode="detail")
    failure = ValueError("private message")
    workflow = uuid4()
    with use_recorder(sink), pytest.raises(ValueError) as error:
        with span("parent", workflow_id=workflow):
            with span("child", task_id="a", label="x" * 800):
                raise failure
    assert error.value is failure
    child, parent, seal = _collect(sink)
    assert (child["duration_ns"], parent["duration_ns"]) == (40, 110)
    assert child["parent_span_id"] == parent["span_id"]
    assert child["context"] == {"workflow_id": str(workflow), "task_id": "a"}
    assert child["outcome"] == "error" and child["attributes"]["error_type"] == "ValueError"
    assert len(child["attributes"]["label"]) == 256 and "private message" not in repr(child)
    assert parent["started_at"].endswith("+00:00") and seal["counts"]["written"] == 2
    assert S_IMODE(sink.path.stat().st_mode) == 0o600


def test_disabled_span_reads_no_clock_and_basic_omits_detailed(tmp_path, monkeypatch):
    with monkeypatch.context() as patch:

        def fail():
            pytest.fail("Disabled instrumentation read the clock")

        patch.setattr(telemetry, "perf_counter_ns", fail)
        with use_recorder(None), span("disabled") as timing, timing.phase("ignored"):
            assert not timing.enabled
    sink = Recorder(tmp_path, mode="basic", idle_every=3)
    with use_recorder(sink):
        for _ in range(5):
            with span("idle") as sample:
                sample.set(result="empty")
        with span("detailed", detail=True) as timing:
            assert not timing.enabled
    rows = _collect(sink)
    assert [item["name"] for item in rows[:-1]] == ["idle", "idle"]
    assert rows[-1]["counts"]["sampled_out"] == 3


def test_threads_keep_contexts_isolated(tmp_path):
    sink = Recorder(tmp_path)
    rendezvous = Barrier(4, timeout=5)

    def worker(task):
        with use_recorder(sink), span("attempt", task_id=task):
            rendezvous.wait()
            with span("handler"):
                pass

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(worker, "ABCD"))
    entries = _collect(sink)[:-1]
    by_id = {entry["span_id"]: entry for entry in entries}
    assert len(entries) == 8
    for entry in entries:
        if entry["name"] == "handler":
            assert entry["context"] == by_id[entry["parent_span_id"]]["context"]


def test_slow_writer_drops_events_without_blocking_producers(tmp_path, monkeypatch):
    started, release = Event(), Event()
    original = Recorder._line

    def stalled(self, event):
        if event["kind"] == "span":
            started.set()
            assert release.wait(8)
        return original(self, event)

    monkeypatch.setattr(Recorder, "_line", stalled)
    sink = Recorder(tmp_path, capacity=2)
    try:
        with use_recorder(sink):
            with span("first"):
                pass
            assert started.wait(5)
            for _ in range(20):
                with span("other"):
                    pass
    finally:
        release.set()
    counts = _collect(sink)[-1]["counts"]
    assert counts["written"] == 3 and counts["dropped_queue"] == 18


def test_export_failure_never_changes_workflow_error_or_result(tmp_path, caplog):
    bad_directory = tmp_path / "file"
    bad_directory.write_text("blocked")
    sink = Recorder(bad_directory)
    with use_recorder(sink), span("successful"):
        value = 42
    with use_recorder(sink), pytest.raises(RuntimeError, match="original"):
        with span("failed"):
            raise RuntimeError("original")
    sink.close()
    assert value == 42 and sink.failed and not sink.path.exists()
    assert "timing observations may be incomplete" in caplog.text


def test_commit_acknowledgment_is_distinct_from_transaction_body_failure(tmp_path):
    sink = Recorder(tmp_path)

    class LostAck:
        def __enter__(self):
            return self

        def __exit__(self, error, *details):
            if error is None:
                raise OSError("proof of commit unavailable")

    with use_recorder(sink):
        with pytest.raises(OSError), span("commit") as observed, transaction(LostAck(), observed):
            pass
        with pytest.raises(ValueError), span("body") as observed, transaction(LostAck(), observed):
            raise ValueError("rejected")
    committed, body, _ = _collect(sink)
    assert committed["attributes"]["transaction_outcome"] == "commit_unacknowledged"
    assert body["attributes"]["transaction_outcome"] == "body_failed"


def test_interrupted_asgi_send_records_partial_response(tmp_path):
    sink = Recorder(tmp_path)
    scope = {"type": "http", "method": "GET", "headers": []}

    async def send(message):
        if message.get("body") == b"last":
            raise BrokenPipeError()

    async def application(scope, receive, send):
        await send({"type": "http.response.start", "status": 200})
        await send({"type": "http.response.body", "body": b"first", "more_body": True})
        await send({"type": "http.response.body", "body": b"last", "more_body": False})

    with use_recorder(sink), pytest.raises(BrokenPipeError):
        asyncio.run(TimingMiddleware(application)(scope, None, send))
    request = _collect(sink)[0]["attributes"]
    assert request["response_bytes"] == 5 and not request["response_complete"]
    assert request["disconnected"] and request["http_status"] == 200
