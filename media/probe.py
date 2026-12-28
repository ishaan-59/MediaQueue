"""FFprobe inspection and the initial local MP4/MOV and JPEG policies."""

import json
import math
import os
import stat
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path

from media.tools import AUDIO_INPUT_CODECS, VIDEO_INPUT_CODECS, MediaTools
from telemetry import span


class MediaValidationError(ValueError):
    """The actual media or its metadata falls outside the supported policy."""


MAX_TIMELINE_SECONDS = 86_400
MP4_BRANDS = frozenset({"isom", "iso2", "iso4", "iso5", "iso6", "avc1", "mp41", "mp42", "M4V "})
_SDR_COLOR = {None, "unknown", "unspecified", "bt709", "bt470bg", "smpte170m", "gamma22", "gamma28", "iec61966-2-1"}
_PROBE_ENTRIES = (
    "format=format_name,duration,start_time:format_tags=major_brand:"
    "stream=index,codec_type,codec_name,width,height,pix_fmt,field_order,sample_aspect_ratio,"
    "color_range,color_space,color_transfer,color_primaries,"
    "avg_frame_rate,r_frame_rate,duration,start_time,channels,sample_rate,nb_read_frames:"
    "stream_disposition=attached_pic:stream_tags=rotate:stream_side_data=side_data_type,rotation"
)


def mov_input(path: Path) -> list[str]:
    """Select the local MOV-family demuxer and disallow external track references."""
    return ["-protocol_whitelist", "file", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0",
            "-i", str(path.absolute())]


@dataclass(frozen=True, slots=True)
class MediaStream:
    index: int
    kind: str
    codec: str | None
    duration: float | None = None
    start: float | None = None
    width: int | None = None
    height: int | None = None
    pixel_format: str | None = None
    aspect_ratio: Fraction | None = None
    average_rate: Fraction | None = None
    nominal_rate: Fraction | None = None
    field_order: str | None = None
    color_range: str | None = None
    colors: tuple[str | None, ...] = ()
    attached_picture: bool = False
    rotation: float | None = None
    side_data: tuple[str, ...] = ()
    channels: int | None = None
    sample_rate: int | None = None
    frame_count: int | None = None


@dataclass(frozen=True, slots=True)
class MediaInfo:
    formats: tuple[str, ...]
    brand: str | None
    duration: float | None
    start: float | None
    streams: tuple[MediaStream, ...]


@dataclass(frozen=True, slots=True)
class VideoInfo:
    media: MediaInfo
    video: MediaStream
    audio: MediaStream | None

    @property
    def frame_period(self) -> float:
        return float(1 / min(rate for rate in (self.video.average_rate, self.video.nominal_rate) if rate is not None))

    @property
    def duration(self) -> float:
        """End of the video stream on the file-relative presentation timeline."""
        return self.video.start - self.media.start + self.video.duration

    @property
    def duration_tolerance(self) -> float:
        return max(0.050, self.frame_period + 0.020)


def _object(value: object, field: str) -> dict:
    if not isinstance(value, dict):
        raise MediaValidationError(f"FFprobe {field} must be an object")
    return value


def _text(value: object, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise MediaValidationError(f"Invalid FFprobe {field}")
    return value


def _time(value: object, field: str) -> float | None:
    if value is None or value == "N/A":
        return None
    try:
        if type(value) not in (str, int, float):
            raise ValueError
        parsed = float(value)
        if not math.isfinite(parsed):
            raise ValueError
    except (ValueError, OverflowError) as exc:
        raise MediaValidationError(f"Invalid FFprobe {field}") from exc
    return parsed


def _integer(value: object, field: str) -> int | None:
    if value is None or value == "N/A":
        return None
    if type(value) is int:
        return value
    if isinstance(value, str) and len(value) <= 20 and value.isascii() and value.isdecimal():
        return int(value)
    raise MediaValidationError(f"Invalid FFprobe {field}")


def _ratio(value: object, field: str) -> Fraction | None:
    if value is None or value in ("N/A", "0/0", "0:1"):
        return None
    try:
        if not isinstance(value, str) or len(value) > 32:
            raise ValueError
        ratio = Fraction(value.replace(":", "/"))
        if ratio <= 0:
            raise ValueError
        return ratio
    except (ValueError, ZeroDivisionError) as exc:
        raise MediaValidationError(f"Invalid FFprobe {field}") from exc


def _stream(raw: object) -> MediaStream:
    data = _object(raw, "stream")
    index = _integer(data.get("index"), "stream index")
    kind = _text(data.get("codec_type"), "stream type")
    if index is None or index < 0 or kind is None:
        raise MediaValidationError("FFprobe stream is missing its index or type")
    disposition = _object(data.get("disposition", {}), "disposition")
    attached = _integer(disposition.get("attached_pic", 0), "attached-picture flag")
    if attached not in (0, 1):
        raise MediaValidationError("Invalid FFprobe attached-picture flag")
    tags = _object(data.get("tags", {}), "stream tags")
    side_data = data.get("side_data_list", [])
    if not isinstance(side_data, list):
        raise MediaValidationError("Invalid FFprobe stream side data")
    return MediaStream(
        index=index, kind=kind, codec=_text(data.get("codec_name"), "codec"),
        duration=_time(data.get("duration"), "stream duration"), start=_time(data.get("start_time"), "stream start"),
        width=_integer(data.get("width"), "width"), height=_integer(data.get("height"), "height"),
        pixel_format=_text(data.get("pix_fmt"), "pixel format"),
        aspect_ratio=_ratio(data.get("sample_aspect_ratio"), "sample aspect ratio"),
        average_rate=_ratio(data.get("avg_frame_rate"), "average frame rate"),
        nominal_rate=_ratio(data.get("r_frame_rate"), "nominal frame rate"),
        field_order=_text(data.get("field_order"), "field order"), color_range=_text(data.get("color_range"), "color range"),
        colors=tuple(_text(data.get(field), field) for field in ("color_space", "color_transfer", "color_primaries")),
        attached_picture=bool(attached), rotation=_time(tags.get("rotate"), "rotation"),
        side_data=tuple(
            _text(_object(item, "stream side data").get("side_data_type"), "side data type") or ""
            for item in side_data
        ),
        channels=_integer(data.get("channels"), "audio channel count"),
        sample_rate=_integer(data.get("sample_rate"), "audio sample rate"),
        frame_count=_integer(data.get("nb_read_frames"), "decoded frame count"),
    )


def parse_probe_json(raw: bytes) -> MediaInfo:
    """Parse the selected FFprobe fields without interpreting absent values as zero."""
    try:
        data = _object(json.loads(raw), "response")
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise MediaValidationError("FFprobe did not produce a valid JSON object") from exc
    container = _object(data.get("format"), "format")
    format_names = _text(container.get("format_name"), "format name")
    streams = data.get("streams")
    if format_names is None or not isinstance(streams, list) or not streams:
        raise MediaValidationError("FFprobe response requires a format and at least one stream")
    parsed = tuple(_stream(stream) for stream in streams)
    if len({stream.index for stream in parsed}) != len(parsed):
        raise MediaValidationError("FFprobe reported duplicate stream indices")
    return MediaInfo(
        tuple(format_names.split(",")),
        _text(_object(container.get("tags", {}), "format tags").get("major_brand"), "major brand"),
        _time(container.get("duration"), "container duration"), _time(container.get("start_time"), "container start"),
        parsed,
    )


def _file_size(path: Path) -> int:
    try:
        info = path.lstat()
    except OSError as exc:
        raise MediaValidationError(f"Cannot access media file: {path}") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
        raise MediaValidationError(f"Media must be a nonempty regular file: {path}")
    return info.st_size


def _probe(tools: MediaTools, input_arguments: list[str], *, count_frames: bool = False) -> MediaInfo:
    result = tools.run_ffprobe([
        "-v", "error", *input_arguments, *(["-count_frames"] if count_frames else []),
        "-show_entries", _PROBE_ENTRIES, "-of", "json",
    ])
    if result.diagnostics:
        raise MediaValidationError(f"FFprobe reported media errors: {result.diagnostics}")
    with span("media.probe_json", detail=True, bytes=len(result.stdout)):
        return parse_probe_json(result.stdout)


def validate_video(info: MediaInfo) -> VideoInfo:
    if "mov" not in info.formats or info.brand not in MP4_BRANDS | {"qt  "}:
        raise MediaValidationError("Input must be a supported MP4 or QuickTime MOV file")
    videos = [stream for stream in info.streams if stream.kind == "video"]
    audios = [stream for stream in info.streams if stream.kind == "audio"]
    if len(videos) != 1 or videos[0].attached_picture or len(audios) > 1 or len(info.streams) != len(videos) + len(audios):
        raise MediaValidationError("Media requires one video stream, at most one audio stream, and no cover art or other tracks")
    video, = videos
    audio = audios[0] if audios else None
    if video.codec not in VIDEO_INPUT_CODECS or video.pixel_format != "yuv420p":
        raise MediaValidationError("Video requires supported H.264, HEVC or MPEG-4 with 8-bit yuv420p pixels")
    if any(value is None or not 2 <= value <= 4096 for value in (video.width, video.height)):
        raise MediaValidationError("Video dimensions must be between 2 and 4096 pixels")
    if video.aspect_ratio not in (None, 1) or video.field_order not in (None, "progressive", "unknown"):
        raise MediaValidationError("Non-square pixels and interlaced video are unsupported")
    descriptors = " ".join(video.side_data).lower()
    if video.rotation not in (None, 0) or any(token in descriptors for token in ("display matrix", "spherical", "stereo 3d")):
        raise MediaValidationError("Rotated or transformed video display metadata is unsupported")
    if video.color_range not in (None, "unknown", "unspecified", "tv") or any(color not in _SDR_COLOR for color in video.colors) or any(
        token in descriptors for token in ("hdr", "mastering display", "content light", "dovi", "dolby vision")
    ):
        raise MediaValidationError("Only supported limited-range SDR color metadata is accepted")
    if video.average_rate is None or any(not 1 <= rate <= 120 for rate in (video.average_rate, video.nominal_rate) if rate is not None):
        raise MediaValidationError("Video requires readable frame-rate metadata within 1 to 120 fps")
    if any(value is None or not 0 < value <= MAX_TIMELINE_SECONDS for value in (video.duration, info.duration)):
        raise MediaValidationError("Video and container require positive durations of at most 24 hours")
    result = VideoInfo(info, video, audio)
    tolerance = result.duration_tolerance
    if (
        info.start is None or video.start is None or abs(info.start) > tolerance
        or not -0.002 <= video.start - info.start <= tolerance
        or abs(result.duration - info.duration) > tolerance + 0.050
    ):
        raise MediaValidationError("Video requires a near-zero start and consistent container and stream timing")
    if audio is not None and (
        audio.codec not in AUDIO_INPUT_CODECS or audio.channels not in (1, 2)
        or audio.sample_rate is None or not 8000 <= audio.sample_rate <= 192000
        or audio.start is None or abs(audio.start - info.start) > tolerance
        or audio.duration is None or audio.duration <= 0
        or abs(audio.start - info.start + audio.duration - result.duration) > tolerance + 0.050
    ):
        raise MediaValidationError("Audio must be an aligned mono or stereo AAC or 16-bit PCM track")
    return result


def inspect_video(tools: MediaTools, path: Path) -> VideoInfo:
    _file_size(path)
    return validate_video(_probe(tools, mov_input(path)))


def inspect_jpeg(tools: MediaTools, path: Path) -> MediaStream:
    if _file_size(path) < 4:
        raise MediaValidationError("JPEG is incomplete")
    try:
        with path.open("rb") as stream:
            start = stream.read(2)
            stream.seek(-2, os.SEEK_END)
            end = stream.read(2)
    except OSError as exc:
        raise MediaValidationError(f"Cannot read JPEG: {path}") from exc
    if (start, end) != (b"\xff\xd8", b"\xff\xd9"):
        raise MediaValidationError("JPEG start or end marker is missing")
    info = _probe(tools, ["-protocol_whitelist", "file", "-f", "mjpeg", "-i", str(path.absolute())], count_frames=True)
    if info.formats != ("mjpeg",) or len(info.streams) != 1:
        raise MediaValidationError("Expected a single JPEG image")
    image, = info.streams
    if image.kind != "video" or image.codec != "mjpeg" or image.frame_count != 1 or not image.width or not image.height:
        raise MediaValidationError("Expected one decodable JPEG with valid dimensions")
    return image
