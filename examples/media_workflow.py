"""Submit, run, or inspect a real compression → trim → thumbnail workflow."""

import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID

import psycopg

from artifact_storage import ArtifactStorage
from media.operations import CONTRACTS, VIDEO_TYPE, create_operations
from media.probe import inspect_jpeg, inspect_video
from media.tools import MediaTools
from workflow_artifacts import get_published_artifact, register_source_artifact, require_artifact_storage
from workflow_engine import WorkflowStatus, get_workflow_status, process_one_artifact_task
from workflow_spec import SourceRef, TaskOutputRef, TaskSpec
from workflow_store import save_artifact_workflow


OUTPUTS = {"compress": "video", "trim": "video", "thumbnail": "image"}


def generate_sample(tools: MediaTools, path: Path, *, with_audio: bool = True) -> None:
    """Make a four-second extensionless source with red then blue frames and an optional test tone."""
    audio_input = ["-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=4"] if with_audio else []
    audio_output = ["-map", "2:a:0", "-c:a", "aac"] if with_audio else ["-an"]
    tools.run_ffmpeg([
        "-hide_banner", "-v", "error", "-nostdin", "-n",
        "-f", "lavfi", "-i", "color=c=red:s=320x180:r=24:d=2",
        "-f", "lavfi", "-i", "color=c=blue:s=320x180:r=24:d=2", *audio_input,
        "-filter_complex", "[0:v:0][1:v:0]concat=n=2:v=1:a=0[video]", "-map", "[video]", *audio_output,
        "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-f", "mp4", str(path.absolute()),
    ])


def submit(db: str, storage: ArtifactStorage, source: Path, args: argparse.Namespace) -> UUID:
    with source.open("rb") as stream:
        source_id = register_source_artifact(db, storage, stream, VIDEO_TYPE)
    return save_artifact_workflow(db, [
        TaskSpec("compress", "media.compress", {"video": SourceRef(source_id)}, {"max_height": args.max_height}),
        TaskSpec("trim", "media.trim", {"video": TaskOutputRef("compress", "video")},
                 {"start_seconds": args.start_seconds, "end_seconds": args.end_seconds}),
        TaskSpec("thumbnail", "media.thumbnail", {"video": TaskOutputRef("trim", "video")},
                 {"timestamp_seconds": args.timestamp_seconds}),
    ], CONTRACTS)


def _video_properties(tools: MediaTools, path: Path) -> dict:
    video = inspect_video(tools, path)
    return {
        "brand": video.media.brand, "container_formats": video.media.formats, "video_codec": video.video.codec,
        "width": video.video.width, "height": video.video.height, "pixel_format": video.video.pixel_format,
        "fps": str(video.video.average_rate), "video_duration_seconds": round(video.duration, 6),
        "container_duration_seconds": video.media.duration, "audio_codec": video.audio.codec if video.audio else None,
        "audio_channels": video.audio.channels if video.audio else None,
        "audio_sample_rate": video.audio.sample_rate if video.audio else None,
    }


def inspect_workflow(db: str, storage: ArtifactStorage, tools: MediaTools, workflow_id: UUID) -> dict:
    status = get_workflow_status(db, workflow_id)
    if status is None:
        raise ValueError(f"Unknown workflow {workflow_id}")
    with psycopg.connect(db) as conn:
        require_artifact_storage(conn, storage)
        source = conn.execute(
            """
            SELECT source.artifact_id, source.storage_key, source.size_bytes
            FROM workflow_input_bindings AS binding JOIN source_artifacts AS source
                ON source.artifact_id = binding.source_artifact_id
            WHERE binding.workflow_id = %s AND binding.task_id = 'compress' AND binding.input_name = 'video'
            """,
            (workflow_id,),
        ).fetchone()
        rows = conn.execute(
            """
            SELECT task.task_id, task.status, attempt.attempt_number, attempt.status,
                EXTRACT(EPOCH FROM attempt.finished_at - attempt.started_at)::double precision
            FROM workflow_tasks AS task LEFT JOIN workflow_task_attempts AS attempt USING (workflow_id, task_id)
            WHERE task.workflow_id = %s ORDER BY task.position, attempt.attempt_number
            """,
            (workflow_id,),
        ).fetchall()
    if source is None:
        raise ValueError("Select a workflow created by this demo")

    source_id, source_key, source_size = source
    source_path = storage.resolve(source_key, source_size)
    tasks = {}
    for task_id, task_status, number, attempt_status, seconds in rows:
        task = tasks.setdefault(task_id, {"task_id": task_id, "status": task_status, "attempts": []})
        if number is not None:
            task["attempts"].append({"number": number, "status": attempt_status, "elapsed_seconds": seconds})
    for task_id, name in OUTPUTS.items():
        artifact = get_published_artifact(db, storage, workflow_id, task_id, name)
        if artifact is None:
            if status is WorkflowStatus.SUCCEEDED:
                raise ValueError(f"Missing official output for {task_id}")
            continue
        if name == "image":
            image = inspect_jpeg(tools, artifact.path)
            properties = {"format": "JPEG", "codec": image.codec, "width": image.width, "height": image.height}
        else:
            properties = _video_properties(tools, artifact.path)
        tasks[task_id]["artifact"] = {
            "artifact_id": str(artifact.artifact_id), "path": str(artifact.path), "size_bytes": artifact.size_bytes,
            **properties,
        }
    return {
        "workflow_id": str(workflow_id), "status": status.value,
        "source": {"artifact_id": str(source_id), "path": str(source_path), "size_bytes": source_size,
                   **_video_properties(tools, source_path)},
        "tasks": list(tasks.values()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-root", type=Path, required=True)
    parser.add_argument("--source", type=Path, help="Local video to register in place of the generated test source")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--submit-only", action="store_true", help="Submit for a separate workflow CLI worker")
    mode.add_argument("--inspect", type=UUID, metavar="WORKFLOW_ID", help="Inspect an existing demo workflow")
    parser.add_argument("--max-height", type=int, default=120)
    parser.add_argument("--start-seconds", type=float, default=2.0)
    parser.add_argument("--end-seconds", type=float, default=3.5)
    parser.add_argument("--timestamp-seconds", type=float, default=0.5)
    args = parser.parse_args()
    db = os.environ.get("DATABASE_URL")
    if not db:
        parser.error("Set DATABASE_URL to a dedicated demo catalog migrated through 006")
    storage = ArtifactStorage(args.storage_root)

    if args.inspect is not None:
        print(json.dumps(inspect_workflow(db, storage, MediaTools.from_environment(), args.inspect), indent=2))
        return

    tools = MediaTools.from_environment() if not args.submit_only or args.source is None else None
    operations = create_operations(tools) if not args.submit_only else None
    if args.source is None:
        with TemporaryDirectory(prefix="mediaqueue-source-") as working:
            path = Path(working) / "source"
            generate_sample(tools, path)
            workflow_id = submit(db, storage, path, args)
    else:
        workflow_id = submit(db, storage, args.source, args)

    if operations is None:
        print(workflow_id)
        return

    started = monotonic()
    while process_one_artifact_task(db, storage, operations, worker_id="media-demo") is not None:
        pass
    elapsed = monotonic() - started
    report = inspect_workflow(db, storage, tools, workflow_id)
    report["worker_loop_seconds"] = round(elapsed, 4)
    print(json.dumps(report, indent=2))
    if report["status"] != WorkflowStatus.SUCCEEDED:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
