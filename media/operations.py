"""Revision 1 software media handlers for the artifact-aware workflow engine."""

import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from types import MappingProxyType

from media.probe import MAX_TIMELINE_SECONDS, MP4_BRANDS, MediaValidationError, VideoInfo, inspect_jpeg, inspect_video, mov_input
from media.tools import MediaConfigurationError, MediaTools, ToolError, ToolTimedOut
from telemetry import span
from workflow_artifacts import ArtifactContext, ArtifactOperation
from workflow_engine import PermanentTaskError, RetryableTaskError, WorkerConfigurationError
from workflow_spec import OperationContract, Parameter


logger = logging.getLogger(__name__)

VIDEO_TYPE = "video"
JPEG_TYPE = "image/jpeg"
DEFAULT_TIMESTAMP = 0
DEFAULT_CRF = 23
DEFAULT_PRESERVE_AUDIO = True
SOFTWARE_PRESET = "medium"
AAC_SAMPLE_RATE = 48_000

THUMBNAIL = OperationContract(
    "media.thumbnail", "1", {"video": {VIDEO_TYPE}}, {"image": JPEG_TYPE},
    {"timestamp_seconds": Parameter("number", required=False, minimum=0, maximum=MAX_TIMELINE_SECONDS)},
)
COMPRESS = OperationContract(
    "media.compress", "1", {"video": {VIDEO_TYPE}}, {"video": VIDEO_TYPE},
    {
        "crf": Parameter("integer", required=False, minimum=0, maximum=51),
        "max_height": Parameter("integer", required=False, minimum=2, maximum=2160),
        "preserve_audio": Parameter("boolean", required=False),
    },
)
TRIM = OperationContract(
    "media.trim", "1", {"video": {VIDEO_TYPE}}, {"video": VIDEO_TYPE},
    {
        "start_seconds": Parameter("number", minimum=0, maximum=MAX_TIMELINE_SECONDS),
        "end_seconds": Parameter("number", minimum=0, maximum=MAX_TIMELINE_SECONDS),
    },
    parameter_order=(("start_seconds", "end_seconds"),),
)

CONTRACTS = MappingProxyType({contract.operation: contract for contract in (THUMBNAIL, COMPRESS, TRIM)})
OPERATION_DEFAULTS = MappingProxyType({
    THUMBNAIL.operation: MappingProxyType({"timestamp_seconds": DEFAULT_TIMESTAMP}),
    COMPRESS.operation: MappingProxyType({"crf": DEFAULT_CRF, "max_height": None, "preserve_audio": DEFAULT_PRESERVE_AUDIO}),
    TRIM.operation: MappingProxyType({}),
})


def _input_arguments(path: Path, start: float | None) -> list[str]:
    seek = ["-ss", f"{start:.6f}", "-accurate_seek"] if start is not None else []
    return ["-noautorotate", *seek, *mov_input(path)]


def _run_ffmpeg(tools: MediaTools, arguments: Sequence[str]) -> None:
    result = tools.run_ffmpeg(["-hide_banner", "-v", "error", "-xerror", "-nostdin", "-n", *arguments])
    if result.diagnostics:
        raise ToolError(f"FFmpeg reported media errors: {result.diagnostics}")


def _inspect_input(tools: MediaTools, context: ArtifactContext) -> VideoInfo:
    artifact = context.inputs["video"]
    with span("media.input_inspection", artifact_id=artifact.artifact_id, input_bytes=artifact.size_bytes) as timing:
        source = inspect_video(tools, artifact.path)
        if timing.enabled:
            timing.set(width=source.video.width, height=source.video.height, seconds=source.duration,
                       fps=float(source.video.average_rate), video_codec=source.video.codec, has_audio=source.audio is not None)
        return source


def _thumbnail(tools: MediaTools, context: ArtifactContext) -> tuple[str, ...]:
    path = context.inputs["video"].path
    source = _inspect_input(tools, context)
    with span("media.parameters") as timing:
        timestamp = round(context.parameters.get("timestamp_seconds", DEFAULT_TIMESTAMP), 6)
        timing.set(timestamp_seconds=timestamp)
        if not 0 <= timestamp < round(source.duration, 6):
            raise MediaValidationError("Thumbnail timestamp must be before the end of the video stream")

    output = context.output_path("image")
    # Select the first available decoded frame at or after the timestamp. The
    # bounded window prevents a distant frame from being used across a gap.
    window = max(0.100, 2 * source.frame_period)
    with span(
        "media.encode",
        encoder="mjpeg",
        width=source.video.width,
        height=source.video.height,
        timestamp_seconds=timestamp,
        quality=3,
    ):
        _run_ffmpeg(
            tools,
            [
                *_input_arguments(path, timestamp),
                "-map",
                f"0:{source.video.index}",
                "-frames:v",
                "1",
                "-t",
                f"{window:.6f}",
                "-an",
                "-fps_mode",
                "passthrough",
                "-c:v",
                "mjpeg",
                "-q:v",
                "3",
                "-pix_fmt",
                "yuvj420p",
                "-map_metadata",
                "-1",
                "-f",
                "image2",
                "-update",
                "1",
                str(output.absolute()),
            ],
        )
    with span("media.output_inspection"):
        if not output.is_file():
            raise MediaValidationError("No decodable video frame was found in the thumbnail timestamp window")
        image = inspect_jpeg(tools, output)
    with span("media.output_verification"):
        if (image.width, image.height) != (source.video.width, source.video.height):
            raise MediaValidationError("Thumbnail dimensions do not match its source")
    return ("image",)


def _dimensions(width: int, height: int, max_height: int | None = None) -> tuple[int, int]:
    target = height if max_height is None else min(height, max_height)
    even_height = target - target % 2
    # Round to the closest even width without exceeding the source dimensions.
    even_width = min(width - width % 2, 2 * ((width * even_height + height) // (2 * height)))
    if even_width < 2 or even_height < 2:
        raise MediaValidationError("Requested height cannot produce usable even dimensions at the source aspect ratio")
    return even_width, even_height


def _encode_video(
    tools: MediaTools,
    path: Path,
    output: Path,
    source: VideoInfo,
    *,
    dimensions: tuple[int, int],
    crf: int,
    preserve_audio: bool,
    start: float | None = None,
    duration: float | None = None,
) -> None:
    audio = source.audio if preserve_audio else None
    width, height = dimensions
    mappings = ["-map", f"0:{source.video.index}"]
    if audio is not None:
        mappings.extend(["-map", f"0:{audio.index}"])
    audio_options = ["-c:a", "aac", "-b:a", "128k", "-ar", str(AAC_SAMPLE_RATE)] if audio is not None else ["-an"]
    resize = (
        ["-vf", f"scale={width}:{height},setsar=1"] if dimensions != (source.video.width, source.video.height) else []
    )
    clip = ["-t", f"{duration:.6f}"] if duration is not None else []
    with span(
        "media.encode",
        encoder="libx264",
        preset=SOFTWARE_PRESET,
        width=width,
        height=height,
        crf=crf,
        start_seconds=start,
        duration_seconds=duration,
        preserve_audio=preserve_audio,
    ):
        _run_ffmpeg(
            tools,
            [
                *_input_arguments(path, start),
                *mappings,
                *clip,
                "-c:v",
                "libx264",
                "-preset",
                SOFTWARE_PRESET,
                "-crf",
                str(crf),
                "-pix_fmt",
                "yuv420p",
                "-fps_mode",
                "passthrough",
                *resize,
                *audio_options,
                "-map_metadata",
                "-1",
                "-map_chapters",
                "-1",
                "-movflags",
                "+faststart",
                "-f",
                "mp4",
                str(output.absolute()),
            ],
        )

    with span("media.output_inspection"):
        encoded = inspect_video(tools, output)
    with span("media.output_verification"):
        _verify_video_output(encoded, source, dimensions, audio, duration)


def _verify_video_output(encoded, source, dimensions, audio, duration):
    if encoded.media.brand not in MP4_BRANDS or encoded.video.codec != "h264":
        raise MediaValidationError("Expected MP4 with H.264 video")
    if (encoded.video.width, encoded.video.height) != dimensions:
        raise MediaValidationError("Encoded video dimensions do not match the requested resize")
    if audio is None:
        if encoded.audio is not None:
            raise MediaValidationError("Encoded video unexpectedly contains audio")
    elif (
        encoded.audio is None or encoded.audio.codec != "aac" or encoded.audio.channels != audio.channels
        or encoded.audio.sample_rate != AAC_SAMPLE_RATE
    ):
        raise MediaValidationError("Expected AAC audio with the source channel count at 48 kHz")

    expected_duration = duration if duration is not None else source.duration
    tolerance = source.duration_tolerance
    if (
        abs(encoded.duration - expected_duration) > tolerance
        or abs(encoded.video.duration - expected_duration) > tolerance
        or abs(encoded.media.duration - expected_duration) > tolerance + 0.050
        or (encoded.audio is not None and abs(encoded.audio.duration - expected_duration) > tolerance + 0.050)
    ):
        raise MediaValidationError(f"Encoded duration {encoded.duration:.6f}s differs from {expected_duration:.6f}s beyond tolerance")


def _compress(tools: MediaTools, context: ArtifactContext) -> tuple[str, ...]:
    path = context.inputs["video"].path
    source = _inspect_input(tools, context)
    with span("media.parameters"):
        dimensions = _dimensions(source.video.width, source.video.height, context.parameters.get("max_height"))
    _encode_video(
        tools, path, context.output_path("video"), source,
        dimensions=dimensions,
        crf=context.parameters.get("crf", DEFAULT_CRF),
        preserve_audio=context.parameters.get("preserve_audio", DEFAULT_PRESERVE_AUDIO),
    )
    return ("video",)


def _trim(tools: MediaTools, context: ArtifactContext) -> tuple[str, ...]:
    path = context.inputs["video"].path
    source = _inspect_input(tools, context)
    with span("media.parameters") as timing:
        start = round(context.parameters["start_seconds"], 6)
        end = round(context.parameters["end_seconds"], 6)
        timing.set(start_seconds=start, end_seconds=end)
        if not 0 <= start < end <= round(source.duration, 6):
            raise MediaValidationError("Trim requires 0 <= start < end <= the video duration")
        duration = round(end - start, 6)
        minimum = max(0.100, 2 * source.frame_period)
        if duration + 0.0000005 < minimum:
            raise MediaValidationError(f"Trim interval is too short for this source (minimum {minimum:.6f}s)")
        dimensions = _dimensions(source.video.width, source.video.height)
    _encode_video(
        tools, path, context.output_path("video"), source,
        dimensions=dimensions, crf=DEFAULT_CRF,
        preserve_audio=True, start=start, duration=duration,
    )
    return ("video",)


def _registered(
    tools: MediaTools, contract: OperationContract, handler: Callable[[MediaTools, ArtifactContext], tuple[str, ...]],
) -> ArtifactOperation:
    def execute(context: ArtifactContext) -> tuple[str, ...]:
        try:
            return handler(tools, context)
        except MediaConfigurationError as exc:
            raise WorkerConfigurationError(str(exc)) from exc
        except ToolTimedOut as exc:
            raise RetryableTaskError(str(exc)) from exc
        except (ToolError, MediaValidationError) as exc:
            raise PermanentTaskError(str(exc)) from exc

    return ArtifactOperation(contract, execute)


def create_operations(tools: MediaTools | None = None) -> dict[str, ArtifactOperation]:
    """Validate the worker once, then expose its production artifact registry."""
    tools = MediaTools.from_environment() if tools is None else tools
    with span("media.preflight") as timing:
        environment = tools.check_environment()
        if timing.enabled:
            timing.set(ffmpeg_version=environment.ffmpeg_version.partition(" version ")[2].partition(" ")[0],
                       ffprobe_version=environment.ffprobe_version.partition(" version ")[2].partition(" ")[0])
    logger.info("Media worker validated %s and %s", environment.ffmpeg_version, environment.ffprobe_version)
    return {
        contract.operation: _registered(tools, contract, handler)
        for contract, handler in ((THUMBNAIL, _thumbnail), (COMPRESS, _compress), (TRIM, _trim))
    }
