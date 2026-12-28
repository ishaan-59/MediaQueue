import shutil
from uuid import uuid4

import pytest

from media.operations import CONTRACTS, VIDEO_TYPE
from media.probe import inspect_jpeg, inspect_video, mov_input
from media.tools import MediaTools, ToolResult
from workflow_artifacts import Artifact, ArtifactContext
from workflow_engine import ClaimedTask, PermanentTaskError
from workflow_spec import OperationContract, SemanticValidationError, SourceRef, TaskSpec, validate_workflow


def _run(registry, staging, operation, source, **parameters):
    staging.mkdir()
    name = "image" if operation == "media.thumbnail" else "video"
    registered = registry[operation]
    source_artifact = Artifact(uuid4(), VIDEO_TYPE, "sources/input", source.stat().st_size, source)
    spec = TaskSpec("process", operation, parameters=parameters)
    registered.contract.validate_parameters(spec)
    context = ArtifactContext(
        ClaimedTask(uuid4(), "process", operation, uuid4(), 1, "test"),
        spec.parameters, {"video": source_artifact}, staging, registered.contract.outputs,
    )
    assert registered.handler(context) == (name,)
    assert list(staging.iterdir()) == [staging / name]
    return staging / name


def _pixel(tools, input_arguments, timestamp=0):
    result = tools.run_ffmpeg([
        "-v", "error", *input_arguments, "-ss", str(timestamp), "-map", "0:v:0", "-frames:v", "1",
        "-vf", "scale=1:1", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1",
    ])
    assert not result.diagnostics
    return tuple(result.stdout)


def _assert_red(pixel):
    red, green, blue = pixel
    assert red > 220 and max(green, blue) < 35


def _assert_blue(pixel):
    red, green, blue = pixel
    assert blue > 220 and max(red, green) < 35


def _decode(tools, output):
    result = tools.run_ffmpeg(["-v", "error", "-xerror", *mov_input(output), "-map", "0", "-f", "null", "-"])
    assert not result.diagnostics


def test_thumbnail_uses_requested_timestamp_and_generates_extensionless_jpeg(media_tools, media_operations, media_sources, tmp_path):
    source, _ = media_sources
    first = _run(media_operations, tmp_path / "first", "media.thumbnail", source)
    later = _run(media_operations, tmp_path / "later", "media.thumbnail", source, timestamp_seconds=2.5)
    assert not source.suffix and not first.suffix and not later.suffix
    for path, check_color in ((first, _assert_red), (later, _assert_blue)):
        image = inspect_jpeg(media_tools, path)
        assert (image.codec, image.width, image.height, image.frame_count) == ("mjpeg", 320, 180, 1)
        check_color(_pixel(media_tools, ["-f", "mjpeg", "-i", str(path)]))


def test_thumbnail_default_works_for_short_video_but_end_is_exclusive(media_tools, media_operations, tmp_path):
    source = tmp_path / "short"
    media_tools.run_ffmpeg([
        "-v", "error", "-f", "lavfi", "-i", "color=c=red:s=128x72:r=25:d=0.2", "-c:v", "libx264",
        "-pix_fmt", "yuv420p", "-f", "mp4", str(source),
    ])
    image = _run(media_operations, tmp_path / "default", "media.thumbnail", source)
    assert inspect_jpeg(media_tools, image).height == 72
    with pytest.raises(PermanentTaskError, match="before the end"):
        _run(media_operations, tmp_path / "end", "media.thumbnail", source, timestamp_seconds=0.2)
    # The timestamp is in range, but falls after the last frame's presentation time.
    with pytest.raises(PermanentTaskError, match="No decodable video frame"):
        _run(media_operations, tmp_path / "gap", "media.thumbnail", source, timestamp_seconds=0.199)


def test_invalid_file_and_multiple_video_tracks_are_permanent(media_tools, media_operations, media_sources, tmp_path):
    corrupt = tmp_path / "corrupt"
    corrupt.write_bytes(b"Declared video with no usable streams")
    with pytest.raises(PermanentTaskError, match="exited with status"):
        _run(media_operations, tmp_path / "invalid", "media.thumbnail", corrupt)

    multiple = tmp_path / "multiple"
    media_tools.run_ffmpeg([
        "-v", "error", *mov_input(media_sources[1]), "-map", "0:v:0", "-map", "0:v:0",
        "-c", "copy", "-f", "mp4", str(multiple),
    ])
    with pytest.raises(PermanentTaskError, match="one video stream"):
        _run(media_operations, tmp_path / "tracks", "media.compress", multiple)


def test_rotated_mov_is_rejected_before_encoding(media_tools, media_operations, media_sources, tmp_path):
    rotated = tmp_path / "rotated"
    media_tools.run_ffmpeg([
        "-v", "error", "-display_rotation", "90", *mov_input(media_sources[1]), "-map", "0:v:0",
        "-c", "copy", "-f", "mov", str(rotated),
    ])
    with pytest.raises(PermanentTaskError, match="transformed video display metadata"):
        _run(media_operations, tmp_path / "image", "media.thumbnail", rotated)


def test_thumbnail_does_not_overwrite_staging(media_operations, media_sources, tmp_path):
    source = media_sources[0]
    operation = media_operations["media.thumbnail"]
    artifact = Artifact(uuid4(), VIDEO_TYPE, "sources/input", source.stat().st_size, source)
    context = ArtifactContext(
        ClaimedTask(uuid4(), "image", "media.thumbnail", uuid4(), 1, "test"), {},
        {"video": artifact}, tmp_path, operation.contract.outputs,
    )
    output = context.output_path("image")
    output.write_bytes(b"existing data")
    with pytest.raises(PermanentTaskError, match="already exists"):
        operation.handler(context)
    assert output.read_bytes() == b"existing data"


def test_compress_resizes_to_even_dimensions_and_preserves_audio(media_tools, media_operations, media_sources, tmp_path):
    source = media_sources[0]
    output = _run(media_operations, tmp_path / "compress", "media.compress", source, max_height=121, crf=28)
    assert not output.suffix
    video = inspect_video(media_tools, output)
    assert (video.media.brand, video.video.codec, video.video.pixel_format) == ("isom", "h264", "yuv420p")
    assert (video.video.width, video.video.height) == (214, 120)
    assert (video.audio.codec, video.audio.channels, video.audio.sample_rate) == ("aac", 1, 48000)
    assert video.duration == pytest.approx(4, abs=0.063)
    assert video.video.average_rate == 24
    _decode(media_tools, output)


def test_compress_removes_audio_only_as_requested_and_does_not_upscale(media_tools, media_operations, media_sources, tmp_path):
    audio, silent = media_sources
    stripped = _run(media_operations, tmp_path / "stripped", "media.compress", audio, preserve_audio=False)
    unscaled = _run(media_operations, tmp_path / "unscaled", "media.compress", silent, max_height=2160)
    for output in (stripped, unscaled):
        video = inspect_video(media_tools, output)
        assert video.audio is None
        assert (video.video.width, video.video.height) == (320, 180)


def test_compress_accepts_an_extensionless_quicktime_mov(media_tools, media_operations, media_sources, tmp_path):
    source = tmp_path / "quicktime"
    media_tools.run_ffmpeg([
        "-v", "error", *mov_input(media_sources[0]), "-map", "0", "-c", "copy", "-f", "mov", str(source),
    ])
    assert inspect_video(media_tools, source).media.brand == "qt  "
    output = _run(media_operations, tmp_path / "compress", "media.compress", source)
    video = inspect_video(media_tools, output)
    assert (video.media.brand, video.video.codec, video.audio.codec) == ("isom", "h264", "aac")


def test_compress_preserves_ordinary_variable_frame_intervals(media_tools, media_operations, tmp_path):
    source = tmp_path / "vfr"
    media_tools.run_ffmpeg([
        "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=160x90:r=24:d=4",
        "-vf", "select='lt(t,2)+not(mod(n,2))'", "-fps_mode", "vfr",
        "-c:v", "libx264", "-pix_fmt", "yuv420p", "-f", "mp4", str(source),
    ])
    output = _run(media_operations, tmp_path / "compress", "media.compress", source)

    def timestamps(path):
        response = media_tools.run_ffprobe([
            "-v", "error", *mov_input(path), "-select_streams", "v:0",
            "-show_entries", "packet=pts_time", "-of", "csv=p=0",
        ])
        return sorted(float(value) for value in response.stdout.splitlines())

    source_pts = timestamps(source)
    assert source_pts[1] - source_pts[0] == pytest.approx(1 / 24, abs=1e-6)
    assert source_pts[-1] - source_pts[-2] == pytest.approx(1 / 12, abs=1e-6)
    assert timestamps(output) == pytest.approx(source_pts, abs=1e-6)


def test_compress_rejects_output_that_does_not_match_requested_dimensions(
    monkeypatch, media_operations, media_sources, tmp_path,
):
    source = media_sources[0]

    def copy_instead_of_resizing(self, arguments):
        shutil.copyfile(source, arguments[-1])
        return ToolResult(b"", "")

    monkeypatch.setattr(MediaTools, "run_ffmpeg", copy_instead_of_resizing)
    with pytest.raises(PermanentTaskError, match="dimensions do not match"):
        _run(media_operations, tmp_path / "compress", "media.compress", source, max_height=120)


@pytest.mark.parametrize("with_audio", [True, False], ids=["audio", "silent"])
def test_trim_selects_intended_interval_and_validates_decodable_output(
    media_tools, media_operations, media_sources, tmp_path, with_audio,
):
    source = media_sources[0 if with_audio else 1]
    output = _run(media_operations, tmp_path / "trim", "media.trim", source, start_seconds=1.37, end_seconds=2.91)
    assert not output.suffix
    video = inspect_video(media_tools, output)
    assert (video.media.brand, video.video.codec, video.video.width, video.video.height) == ("isom", "h264", 320, 180)
    assert video.duration == pytest.approx(1.54, abs=0.063)
    assert (video.audio is not None) == with_audio
    if with_audio:
        assert video.audio.codec == "aac"
        assert video.audio.duration == pytest.approx(1.54, abs=0.113)
    _assert_red(_pixel(media_tools, mov_input(output), 0.45))
    _assert_blue(_pixel(media_tools, mov_input(output), 0.80))
    _decode(media_tools, output)


@pytest.mark.parametrize("parameters,message", [
    ({"start_seconds": 2, "end_seconds": 4.1}, "video duration"),
    ({"start_seconds": 2, "end_seconds": 2.04}, "too short"),
])
def test_trim_rejects_intervals_incompatible_with_source(media_operations, media_sources, tmp_path, parameters, message):
    with pytest.raises(PermanentTaskError, match=message):
        _run(media_operations, tmp_path / "trim", "media.trim", media_sources[0], **parameters)


@pytest.mark.parametrize("operation,parameters,message", [
    ("media.thumbnail", {"timestamp_seconds": -1}, "invalid parameter"),
    ("media.compress", {"crf": 52}, "invalid parameter"),
    ("media.compress", {"crf": 23.5}, "invalid parameter"),
    ("media.compress", {"max_height": 1}, "invalid parameter"),
    ("media.compress", {"preserve_audio": 0}, "invalid parameter"),
    ("media.compress", {"ffmpeg_args": ["-y"]}, "unexpected"),
    ("media.trim", {"start_seconds": 1, "end_seconds": 1}, "start_seconds < end_seconds"),
    ("media.trim", {"start_seconds": 2, "end_seconds": 1}, "start_seconds < end_seconds"),
    ("media.trim", {"start_seconds": -1, "end_seconds": 2}, "invalid parameter"),
    ("media.trim", {"start_seconds": 0, "end_seconds": float("inf")}, "finite"),
])
def test_contract_rejects_invalid_parameters_before_execution(operation, parameters, message):
    source_id = uuid4()
    with pytest.raises(SemanticValidationError, match=message):
        spec = TaskSpec("task", operation, {"video": SourceRef(source_id)}, parameters)
        validate_workflow([spec], CONTRACTS, {source_id: VIDEO_TYPE})


def test_parameter_order_changes_fingerprint_only_for_contracts_using_it():
    original = OperationContract("demo.compat", "1")
    assert original.fingerprint == "d4cbe502679aac1640ffcd58bec7e43e63fa4f00eb15a932da879ad8e5873fb5"
    trim = CONTRACTS["media.trim"]
    without_order = OperationContract(trim.operation, trim.revision, trim.inputs, trim.outputs, trim.parameters)
    assert without_order.fingerprint != trim.fingerprint
