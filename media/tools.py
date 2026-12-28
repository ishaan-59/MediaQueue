"""Bounded subprocess execution and FFmpeg worker preflight."""

import math
import os
import re
import selectors
import shutil
import signal
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from time import monotonic

from telemetry import span

STDOUT_LIMIT = 256 * 1024
DIAGNOSTIC_LIMIT = 8 * 1024
REQUIRED_ENCODERS = frozenset({"libx264", "aac", "mjpeg"})
VIDEO_INPUT_CODECS = frozenset({"h264", "hevc", "mpeg4"})
AUDIO_INPUT_CODECS = frozenset({"aac", "pcm_s16le", "pcm_s16be"})


class MediaConfigurationError(ValueError):
    """The worker cannot run its configured media tools."""


class ToolError(RuntimeError):
    """A launched media tool failed or produced an unusable response."""


class ToolTimedOut(ToolError):
    """A media invocation exceeded its wall-clock timeout and was reaped."""


@dataclass(frozen=True, slots=True)
class ToolResult:
    stdout: bytes
    diagnostics: str


def _timeout_seconds(value: float) -> float:
    if type(value) not in (int, float) or not 0 < value <= 86_400 or not math.isfinite(value):
        raise MediaConfigurationError("Media timeouts must be finite seconds in the interval (0, 86400]")
    return float(value)


def _diagnostics(tail: bytearray) -> str:
    return tail.decode("utf-8", errors="replace").strip()


def _kill_and_reap(process: subprocess.Popen) -> None:
    # start_new_session makes this PID the leader of a group owned by this
    # invocation. It has not been reaped, so its PID cannot be reused here.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        process.wait()


def run_tool(executable: Path, arguments: Sequence[str], *, timeout: float, stdout_limit: int = STDOUT_LIMIT) -> ToolResult:
    """Run a trusted argument list, retaining bounded stdout and the tail of stderr."""
    label = executable.name if executable.name in ("ffmpeg", "ffprobe") else "other"
    with span("media.subprocess", tool=label) as timing:
        return _run_tool(executable, arguments, timeout, stdout_limit, timing)


def _run_tool(executable, arguments, timeout, stdout_limit, timing):
    timeout = _timeout_seconds(timeout)
    if type(stdout_limit) is not int or stdout_limit < 1:
        raise ValueError("stdout_limit must be a positive integer")
    command = [str(executable), *arguments]
    deadline = monotonic() + timeout
    try:
        with timing.phase("launch_ns"):
            process = subprocess.Popen(
                command, shell=False, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, start_new_session=True,
            )
    except OSError as exc:
        timing.set(result="launch_failed")
        raise MediaConfigurationError(f"Cannot launch {executable}: {exc.strerror or exc}") from exc

    launched_at = timing.stamp()
    timing.bind(subprocess_pid=process.pid)
    stdout = bytearray()
    stderr = bytearray()
    stderr_read = 0
    with process:
        try:
            with selectors.DefaultSelector() as streams:
                streams.register(process.stdout, selectors.EVENT_READ, "stdout")
                streams.register(process.stderr, selectors.EVENT_READ, "stderr")
                while streams.get_map():
                    remaining = deadline - monotonic()
                    if remaining <= 0 or not (ready := streams.select(remaining)):
                        raise subprocess.TimeoutExpired(command, timeout)
                    for key, _ in ready:
                        chunk = os.read(key.fd, 65_536)
                        if not chunk:
                            streams.unregister(key.fileobj)
                        elif key.data == "stderr":
                            stderr_read += len(chunk)
                            stderr.extend(chunk)
                            if len(stderr) > DIAGNOSTIC_LIMIT:
                                del stderr[:-DIAGNOSTIC_LIMIT]
                        elif len(stdout) + len(chunk) > stdout_limit:
                            timing.set(result="stdout_limit")
                            raise ToolError(f"{executable.name} exceeded the {stdout_limit}-byte stdout limit")
                        else:
                            stdout.extend(chunk)
            status = process.wait(timeout=max(0, deadline - monotonic()))
        except subprocess.TimeoutExpired as exc:
            timing.set(result="timeout")
            timing.elapsed("until_timeout_detection_ns", launched_at)
            with timing.phase("terminate_reap_ns"):
                _kill_and_reap(process)
            raise ToolTimedOut(f"{executable.name} timed out after {timeout:g}s. {_diagnostics(stderr)}") from exc
        except BaseException:
            with timing.phase("terminate_reap_ns"):
                _kill_and_reap(process)
            raise
        finally:
            timing.elapsed("runtime_through_wait_ns", launched_at)
            timing.set(exit_code=process.returncode, stdout_retained_bytes=len(stdout), stderr_read_bytes=stderr_read,
                       stderr_retained_bytes=len(stderr))

    diagnostics = _diagnostics(stderr)
    timing.set(result="exit_nonzero" if status else "exit_zero")
    if status != 0:
        raise ToolError(f"{executable.name} exited with status {status}. {diagnostics}")
    return ToolResult(bytes(stdout), diagnostics)


def _locate(command: str | Path) -> Path:
    executable = shutil.which(str(command))
    if executable is None:
        raise MediaConfigurationError(f"Media executable not found or not executable: {command}")
    return Path(executable).absolute()


def _version(result: ToolResult, program: str) -> str:
    lines = result.stdout.decode("utf-8", errors="replace").splitlines()
    if not lines or not lines[0].startswith(f"{program} version "):
        raise MediaConfigurationError(f"Unexpected version response from {program}")
    return lines[0]


def _format_names(result: ToolResult, flag: str) -> set[str]:
    matches = re.findall(rb"^\s*([DE]+)\s+([\w,]+)\s+", result.stdout, re.MULTILINE)
    return {name for flags, names in matches if flag.encode() in flags for name in names.decode().split(",")}


def _check_codecs(result: ToolResult, program: str, kind: str, required: frozenset[str]) -> frozenset[str]:
    codecs = frozenset(
        name.decode() for name in re.findall(rb"^\s*[VAS][A-Z.]{5}\s+(\w+)\s+", result.stdout, re.MULTILINE)
    )
    if missing := required - codecs:
        raise MediaConfigurationError(f"{program} is missing required {kind}: {', '.join(sorted(missing))}")
    return codecs


@dataclass(frozen=True, slots=True)
class MediaEnvironment:
    ffmpeg_version: str
    ffprobe_version: str
    encoders: frozenset[str]


@dataclass(frozen=True, slots=True)
class MediaTools:
    ffmpeg: Path
    ffprobe: Path
    ffmpeg_timeout: float = 300
    ffprobe_timeout: float = 15

    def __post_init__(self) -> None:
        _timeout_seconds(self.ffmpeg_timeout)
        _timeout_seconds(self.ffprobe_timeout)

    @classmethod
    def discover(
        cls, *, ffmpeg: str | Path = "ffmpeg", ffprobe: str | Path = "ffprobe",
        ffmpeg_timeout: float = 300, ffprobe_timeout: float = 15,
    ) -> "MediaTools":
        return cls(_locate(ffmpeg), _locate(ffprobe), ffmpeg_timeout, ffprobe_timeout)

    @classmethod
    def from_environment(cls) -> "MediaTools":
        def seconds(name: str, default: str) -> float:
            try:
                return float(os.environ.get(name, default))
            except ValueError as exc:
                raise MediaConfigurationError(f"{name} must be a number of seconds") from exc

        return cls.discover(
            ffmpeg=os.environ.get("MEDIAQUEUE_FFMPEG", "ffmpeg"),
            ffprobe=os.environ.get("MEDIAQUEUE_FFPROBE", "ffprobe"),
            ffmpeg_timeout=seconds("MEDIAQUEUE_FFMPEG_TIMEOUT_SECONDS", "300"),
            ffprobe_timeout=seconds("MEDIAQUEUE_FFPROBE_TIMEOUT_SECONDS", "15"),
        )

    def run_ffmpeg(self, arguments: Sequence[str]) -> ToolResult:
        with span("media.ffmpeg"):
            return run_tool(self.ffmpeg, arguments, timeout=self.ffmpeg_timeout)

    def run_ffprobe(self, arguments: Sequence[str]) -> ToolResult:
        with span("media.ffprobe"):
            return run_tool(self.ffprobe, arguments, timeout=self.ffprobe_timeout)

    def check_environment(self) -> MediaEnvironment:
        """Verify the binaries, software encoders, and formats before registering handlers."""
        def ffmpeg_info(option: str) -> ToolResult:
            return run_tool(self.ffmpeg, [option], timeout=min(self.ffmpeg_timeout, self.ffprobe_timeout))

        try:
            ffmpeg_version = _version(ffmpeg_info("-version"), "ffmpeg")
            ffprobe_version = _version(self.run_ffprobe(["-version"]), "ffprobe")
            encoders = _check_codecs(ffmpeg_info("-encoders"), "FFmpeg", "encoders", REQUIRED_ENCODERS)
            decoders = VIDEO_INPUT_CODECS | AUDIO_INPUT_CODECS | {"mjpeg"}
            _check_codecs(ffmpeg_info("-decoders"), "FFmpeg", "decoders", decoders)
            _check_codecs(self.run_ffprobe(["-decoders"]), "FFprobe", "decoders", decoders)
            filters = ffmpeg_info("-filters").stdout
            if any(not re.search(rb"^\s*[A-Z.]+\s+" + name + rb"\s+", filters, re.MULTILINE)
                   for name in (b"scale", b"setsar")):
                raise MediaConfigurationError("FFmpeg must support the scale and setsar video filters")
            if not {"mp4", "image2"} <= _format_names(ffmpeg_info("-muxers"), "E"):
                raise MediaConfigurationError("FFmpeg must support the MP4 and image2 output muxers")
            if "mov" not in _format_names(ffmpeg_info("-demuxers"), "D"):
                raise MediaConfigurationError("FFmpeg must support the MOV/MP4 input demuxer")
            if not {"mov", "mjpeg"} <= _format_names(self.run_ffprobe(["-demuxers"]), "D"):
                raise MediaConfigurationError("FFprobe must support the MOV/MP4 and MJPEG input demuxers")
        except ToolError as exc:
            raise MediaConfigurationError(f"Media worker preflight failed: {exc}") from exc
        return MediaEnvironment(ffmpeg_version, ffprobe_version, encoders)
