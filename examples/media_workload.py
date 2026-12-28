"""Reproducible media inputs and assertions for the seven-task workload."""

import hashlib
from dataclasses import dataclass
from media.probe import inspect_jpeg, inspect_video, mov_input
from workflow_spec import SourceRef, TaskOutputRef, TaskSpec


@dataclass(frozen=True)
class Workload:
    width: int
    height: int
    seconds: int
    fps: int = 24

    def time(self, representative_seconds):
        return representative_seconds * self.seconds / 60


WORKLOADS = {
    "light": Workload(320, 180, 5),
    "moderate": Workload(1280, 720, 20),
    "representative": Workload(1920, 1080, 60),
}
COLORS = ("red", "lime", "blue", "yellow")
OUTPUTS = {"A": "video", "B": "video", "C": "image", "D": "video", "E": "video", "F": "image", "G": "image"}
UPSTREAM = {"D": "A", "E": "B", "F": "D", "G": "E"}


def source_arguments(workload, path):
    period = workload.seconds / 4
    filters = ["noise=alls=8:allf=t+u:all_seed=223"]
    for index, color in enumerate(COLORS):
        interval = f"gte(t,{index * period})*lt(t,{(index + 1) * period})"
        filters.append(f"drawbox=x=0:y=0:w=iw/4:h=ih/3:color={color}:t=fill:enable='{interval}'")
    return [
        "-v", "error", "-nostdin", "-n", "-f", "lavfi", "-i",
        f"testsrc2=s={workload.width}x{workload.height}:r={workload.fps}:d={workload.seconds}",
        "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=48000:duration={workload.seconds}",
        "-map", "0:v:0", "-map", "1:a:0", "-vf", ",".join(filters),
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-f", "mp4", str(path.absolute()),
    ]


def generate_source(tools, workload, path):
    tools.run_ffmpeg(source_arguments(workload, path))


def parallel_specs(source_id, workload, *, invalid_trim=False):
    source = {"video": SourceRef(source_id)}
    from_a = {"video": TaskOutputRef("A", "video")}
    from_b = {"video": TaskOutputRef("B", "video")}
    clip_timestamp = {"timestamp_seconds": workload.time(7.5)}
    return [
        TaskSpec("A", "media.compress", source, {"max_height": 720}),
        TaskSpec("B", "media.compress", source, {"max_height": 480}),
        TaskSpec("C", "media.thumbnail", source, {"timestamp_seconds": workload.time(52.5)}),
        TaskSpec("D", "media.trim", from_a, {
            "start_seconds": workload.time(10),
            "end_seconds": workload.seconds + 1 if invalid_trim else workload.time(25),
        }),
        TaskSpec("E", "media.trim", from_b, {"start_seconds": workload.time(30), "end_seconds": workload.time(45)}),
        TaskSpec("F", "media.thumbnail", {"video": TaskOutputRef("D", "video")}, clip_timestamp),
        TaskSpec("G", "media.thumbnail", {"video": TaskOutputRef("E", "video")}, clip_timestamp, ("D",)),
    ]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def video_properties(info):
    return {
        "size": [info.video.width, info.video.height], "video_codec": info.video.codec,
        "seconds": info.duration, "fps": str(info.video.average_rate), "brand": info.media.brand,
        "audio": {"codec": info.audio.codec, "channels": info.audio.channels, "rate": info.audio.sample_rate}
        if info.audio else None,
    }


def _marker(tools, path, width, height, timestamp, *, jpeg=False):
    arguments = ["-protocol_whitelist", "file", "-f", "mjpeg", "-i", str(path)] if jpeg else mov_input(path)
    # Sample well inside the marker, away from the colored edge and compression ringing.
    x, y = (width // 8) & ~1, (height // 6) & ~1
    result = tools.run_ffmpeg([
        "-v", "error", "-nostdin", *arguments, "-ss", str(timestamp), "-frames:v", "1",
        "-vf", f"crop=4:4:{x}:{y},scale=1:1", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1",
    ])
    pixels = list(result.stdout)
    if len(pixels) != 3:
        raise AssertionError(f"No decodable marker in {path} at {timestamp}s")
    return pixels


def verify_media(tools, workload, source, artifacts, *, generated):
    """Verify actual codecs, dimensions, timing, audio, digests, and known marker colors."""
    original = inspect_video(tools, source)
    if (original.video.width, original.video.height, original.video.average_rate) != (
        workload.width, workload.height, workload.fps,
    ) or abs(original.duration - workload.seconds) > original.duration_tolerance:
        raise AssertionError("Source does not match the selected workload dimensions, frame rate and duration")
    sizes = {}
    for task, cap in (("A", 720), ("B", 480)):
        height = min(workload.height, cap)
        sizes[task] = [2 * round(workload.width * height / workload.height / 2), height]
    sizes.update(C=[workload.width, workload.height], D=sizes["A"], E=sizes["B"], F=sizes["A"], G=sizes["B"])
    samples = {
        "A": [(workload.time(22), "lime")], "B": [(workload.time(37), "blue")],
        "C": [(0, "yellow")], "D": [(workload.time(2), "red"), (workload.time(11), "lime")],
        "E": [(workload.time(2), "blue"), (workload.time(11), "blue")],
        "F": [(0, "lime")], "G": [(0, "blue")],
    }
    wanted = {"red": (255, 0, 0), "lime": (0, 255, 0), "blue": (0, 0, 255), "yellow": (255, 255, 0)}
    verified = {}
    for task, artifact in artifacts.items():
        path = artifact.path
        jpeg = OUTPUTS[task] == "image"
        if jpeg:
            image = inspect_jpeg(tools, path)
            properties = {"size": [image.width, image.height], "format": "jpeg", "codec": image.codec}
        else:
            info = inspect_video(tools, path)
            properties = video_properties(info)
            expected_seconds = workload.seconds if task in ("A", "B") else workload.time(15)
            expected_audio = {"codec": "aac", "channels": original.audio.channels, "rate": 48000} if original.audio else None
            if (
                properties["video_codec"] != "h264" or properties["audio"] != expected_audio
                or abs(info.duration - expected_seconds) > original.duration_tolerance
            ):
                raise AssertionError(f"{task} has unexpected video or audio properties: {properties}")
        if properties["size"] != sizes[task]:
            raise AssertionError(f"{task} produced {properties['size']}, expected {sizes[task]}")
        markers = []
        if generated:
            for seconds, color in samples[task]:
                pixel = _marker(tools, path, *sizes[task], seconds, jpeg=jpeg)
                if any(abs(actual - target) > 35 for actual, target in zip(pixel, wanted[color])):
                    raise AssertionError(f"{task} at {seconds}s: expected {color}, got {pixel}")
                markers.append({"seconds": seconds, "color": color, "rgb": pixel})
        if path.stat().st_size != artifact.size_bytes or path.stat().st_mode & 0o222:
            raise AssertionError(f"{task} has inconsistent published size or permissions")
        verified[task] = {
            "id": str(artifact.artifact_id), "key": artifact.storage_key, "bytes": artifact.size_bytes,
            "sha256": digest(path), "properties": properties, "markers": markers,
        }
    return verified
