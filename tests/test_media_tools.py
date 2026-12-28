import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from media import tools as media_tools
from media.probe import MediaValidationError, mov_input, parse_probe_json, validate_video
from media.tools import DIAGNOSTIC_LIMIT, MediaConfigurationError, MediaTools, ToolError, ToolResult, ToolTimedOut, run_tool


PYTHON = Path(sys.executable)


@pytest.fixture
def probe_data():
    return {
        "format": {"format_name": "mov,mp4", "duration": "4.000", "start_time": "0", "tags": {"major_brand": "isom"}},
        "streams": [{
            "index": 0, "codec_type": "video", "codec_name": "h264", "duration": "4.000",
            "start_time": "0", "width": 320, "height": 180, "pix_fmt": "yuv420p",
            "avg_frame_rate": "24/1", "r_frame_rate": "24/1", "sample_aspect_ratio": "1:1",
        }],
    }


def parse(data):
    return parse_probe_json(json.dumps(data).encode())


def test_probe_reads_measurements_and_distinguishes_missing_metadata(probe_data):
    video = validate_video(parse(probe_data))
    assert (video.video.width, video.video.height, video.duration, video.frame_period) == (320, 180, 4, 1 / 24)
    assert video.audio is None

    del probe_data["streams"][0]["duration"]
    incomplete = parse(probe_data)
    assert incomplete.streams[0].duration is None
    with pytest.raises(MediaValidationError, match="positive durations"):
        validate_video(incomplete)


@pytest.mark.parametrize("raw", [b"{broken", b'{"format":{"format_name":"mov"},"streams":{}}'])
def test_probe_rejects_malformed_responses(raw):
    with pytest.raises(MediaValidationError):
        parse_probe_json(raw)


@pytest.mark.parametrize("field,value", [
    ("duration", "NaN"), ("start_time", "Infinity"), ("avg_frame_rate", "1/0"), ("width", True), ("index", -1),
])
def test_probe_rejects_invalid_numeric_metadata(probe_data, field, value):
    probe_data["streams"][0][field] = value
    with pytest.raises(MediaValidationError):
        parse(probe_data)


@pytest.mark.parametrize("changes,message", [
    ({"attached_picture": True}, "cover art"),
    ({"aspect_ratio": 2}, "Non-square"),
    ({"side_data": ("Display Matrix",)}, "transformed"),
    ({"colors": ("smpte2084",)}, "SDR"),
    ({"average_rate": 240}, "frame-rate"),
])
def test_video_policy_rejects_unsupported_metadata(probe_data, changes, message):
    info = parse(probe_data)
    stream = replace(info.streams[0], **changes)
    with pytest.raises(MediaValidationError, match=message):
        validate_video(replace(info, streams=(stream,)))


def test_missing_binary_and_invalid_worker_timeout_fail_configuration(monkeypatch, tmp_path):
    missing = tmp_path / "ffprobe"
    with pytest.raises(MediaConfigurationError, match="not found or not executable"):
        MediaTools.discover(ffmpeg=PYTHON, ffprobe=missing)
    with pytest.raises(MediaConfigurationError, match="Cannot launch"):
        run_tool(missing, [], timeout=1)

    monkeypatch.setenv("MEDIAQUEUE_FFMPEG_TIMEOUT_SECONDS", "inf")
    with pytest.raises(MediaConfigurationError, match="finite seconds"):
        MediaTools.from_environment()


def test_missing_software_encoder_fails_preflight(monkeypatch):
    ffmpeg, ffprobe = Path("/tools/ffmpeg"), Path("/tools/ffprobe")
    replies = {
        (ffmpeg, "-version"): b"ffmpeg version sample\n",
        (ffprobe, "-version"): b"ffprobe version sample\n",
        (ffmpeg, "-encoders"): b" V..... libx264 video\n V..... mjpeg image\n",
    }

    def run(executable, args, *, timeout):
        return ToolResult(replies[executable, args[0]], "")

    monkeypatch.setattr(media_tools, "run_tool", run)
    with pytest.raises(MediaConfigurationError, match="missing required encoders: aac"):
        MediaTools(ffmpeg, ffprobe).check_environment()


def test_arguments_are_literal_and_local(tmp_path):
    path = tmp_path / "video; $USER"
    args = mov_input(path)
    assert args == [
        "-protocol_whitelist", "file", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0", "-i", str(path),
    ]
    result = run_tool(PYTHON, ["-c", "import sys; print(sys.argv[1])", args[-1]], timeout=5)
    assert result.stdout.decode().strip() == str(path)


def test_nonzero_exit_retains_bounded_diagnostic_tail():
    with pytest.raises(ToolError, match=r"exited with status 7\.") as failure:
        run_tool(PYTHON, [
            "-c", "import sys; sys.stderr.write('BEGIN' + 'x' * 200000 + 'END'); sys.exit(7)",
        ], timeout=5)
    message = str(failure.value)
    assert message.endswith("END") and "BEGIN" not in message
    assert len(message.rsplit(". ", 1)[1]) == DIAGNOSTIC_LIMIT


@pytest.mark.parametrize("script,timeout,exception,message", [
    ("import time; time.sleep(30)", 0.25, ToolTimedOut, "timed out"),
    ("import sys, time; sys.stdout.write('x' * 200000); sys.stdout.flush(); time.sleep(30)", 5, ToolError, "stdout limit"),
])
def test_failure_terminates_only_owned_group_and_reaps_child(monkeypatch, script, timeout, exception, message):
    launched = []
    killed = []
    popen, killpg = subprocess.Popen, os.killpg

    def spawn(*args, **kwargs):
        assert kwargs["start_new_session"] and not kwargs["shell"]
        assert kwargs["stdin"] == subprocess.DEVNULL
        process = popen(*args, **kwargs)
        launched.append(process)
        return process

    def terminate(group, signal):
        killed.append(group)
        killpg(group, signal)

    monkeypatch.setattr(media_tools.subprocess, "Popen", spawn)
    monkeypatch.setattr(media_tools.os, "killpg", terminate)
    with pytest.raises(exception, match=message):
        run_tool(PYTHON, ["-c", script], timeout=timeout, stdout_limit=100)
    process, = launched
    assert killed == [process.pid] and process.returncode < 0
    assert process.stdout.closed and process.stderr.closed
    with pytest.raises(ChildProcessError):
        os.waitpid(process.pid, os.WNOHANG)
