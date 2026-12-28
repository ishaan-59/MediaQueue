"""Exercise the local MediaQueue service with HTTP uploads and verified downloads."""

import argparse
import http.client
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns, sleep
from urllib.parse import urlencode, urlsplit
from uuid import UUID, uuid4

from examples.media_workload import WORKLOADS, _marker, generate_source, parallel_specs, video_properties
from media.probe import inspect_jpeg, inspect_video
from media.tools import MediaTools
from telemetry import span
from workflow_spec import SourceRef


class LocalAPI:
    def __init__(self, base_url):
        parsed = urlsplit(base_url)
        if parsed.scheme != "http" or parsed.netloc not in (
            parsed.hostname, f"{parsed.hostname}:{parsed.port}", "[::1]", f"[::1]:{parsed.port}",
        ) or parsed.hostname not in ("localhost", "127.0.0.1", "::1") or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
            raise ValueError("Use a local HTTP API URL such as http://127.0.0.1:8000.")
        self.host, self.port = parsed.hostname, parsed.port

    def request(self, method, path, *, body=None, headers=None, expected=200, download=None):
        request_id = uuid4()
        started = perf_counter_ns()
        with span("client.http", request_id=request_id, method=method, download=download is not None) as timing:
            result = self._request(method, path, body, (headers or {}) | {"X-Request-ID": str(request_id)},
                                   expected, download)
            self.last_observation.update(request_id=str(request_id), started_ns=started)
            timing.set(http_status=expected, received_bytes=self.last_observation["bytes"],
                       receipt_ns=self.last_observation["received_ns"] - started)
            return result

    def _request(self, method, path, body, headers, expected, download):
        connection = http.client.HTTPConnection(self.host, self.port, timeout=45)
        try:
            connection.request(method, path, body=body, headers=headers or {})
            with connection.getresponse() as response:
                if response.status != expected:
                    raise RuntimeError(f"{method} {path} returned {response.status}: {response.read(4096).decode(errors='replace')}")
                if download is not None:
                    with download.open("xb") as stream:
                        shutil.copyfileobj(response, stream)
                        received = perf_counter_ns()
                    self.last_observation = {"received_ns": received, "bytes": download.stat().st_size}
                    return {"bytes": download.stat().st_size, "content_type": response.getheader("Content-Type")}
                raw = response.read()
                self.last_observation = {"received_ns": perf_counter_ns(), "bytes": len(raw)}
                return json.loads(raw)
        finally:
            connection.close()

    def post(self, path, body, expected=202):
        return self.request("POST", path, body=json.dumps(body).encode(),
                            headers={"Content-Type": "application/json"}, expected=expected)

    def upload(self, route, source, expected):
        boundary = uuid4().hex
        prefix = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="source.mp4"\r\n'
                  "Content-Type: video/mp4\r\n\r\n").encode()
        suffix = f"\r\n--{boundary}--\r\n".encode()

        def body():
            yield prefix
            with source.open("rb") as media:
                yield from iter(lambda: media.read(65536), b"")
            yield suffix

        return self.request("POST", route, body=body(), expected=expected, headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Content-Length": str(len(prefix) + source.stat().st_size + len(suffix)),
        })


def workflow_body(source_id):
    tasks = []
    for spec in parallel_specs(UUID(source_id), WORKLOADS["moderate"]):
        if spec.task_id in ("E", "G"):
            continue
        inputs = {
            name: {"kind": "source", "artifact_id": str(ref.artifact_id)} if isinstance(ref, SourceRef) else {
                "kind": "task_output", "task_id": ref.task_id, "output_name": ref.output_name,
            }
            for name, ref in spec.inputs.items()
        }
        tasks.append({
            "task_id": spec.task_id, "operation": spec.operation, "inputs": inputs,
            "parameters": spec.parameter_data(), "control_dependencies": ["C"] if spec.task_id == "F" else [],
        })
    return {"tasks": tasks}


def poll_workflow(api, url):
    states = []
    polls = []
    deadline = monotonic() + 180
    while monotonic() < deadline:
        snapshot = api.request("GET", url)
        polls.append(dict(api.last_observation, status=snapshot["status"]))
        state = {"workflow": snapshot["status"], "tasks": {task["task_id"]: task["status"] for task in snapshot["tasks"]}}
        if not states or state != states[-1]:
            states.append(state)
        if snapshot["status"] == "succeeded":
            return states, snapshot, polls
        if snapshot["status"] == "failed":
            raise RuntimeError(f"Workflow failed: {snapshot}")
        sleep(0.20)
    raise TimeoutError(f"Workflow did not reach a terminal state: {url}")


def verify_downloads(api, tools, url, output_dir):
    expected = {"A": (1280, 720), "B": (854, 480), "C": (1280, 720), "D": (1280, 720), "F": (1280, 720)}
    receipts = {}
    downloads = []
    for item in api.request("GET", f"{url}/artifacts"):
        task = item["task_id"]
        jpeg = item["artifact_type"] == "image/jpeg"
        filename = output_dir / f"{task}-{'image.jpg' if jpeg else 'video.mp4'}"
        downloaded = api.request("GET", item["content_url"], download=filename)
        downloads.append((item, filename, downloaded, dict(api.last_observation)))
    for item, filename, downloaded, transfer in downloads:
        task = item["task_id"]
        jpeg = item["artifact_type"] == "image/jpeg"
        if api.request("GET", f"/artifacts/{item['artifact_id']}") != item or downloaded["bytes"] != item["size_bytes"]:
            raise RuntimeError(f"Metadata and download disagree for {task}")
        if jpeg:
            image = inspect_jpeg(tools, filename)
            size = image.width, image.height
            pixel = _marker(tools, filename, *size, 0, jpeg=True)
            if pixel[1] < 220 or pixel[2] > 35 or (task == "C") != (pixel[0] > 220):
                raise RuntimeError(f"Unexpected thumbnail marker for {task}: {pixel}")
            properties = {"size": size, "codec": image.codec, "marker_rgb": pixel}
        else:
            video = inspect_video(tools, filename)
            size = video.video.width, video.video.height
            properties = video_properties(video)
            seconds = 5 if task == "D" else 20
            if abs(video.duration - seconds) > video.duration_tolerance or video.audio is None or video.audio.codec != "aac":
                raise RuntimeError(f"Unexpected video duration or audio for {task}")
            if task == "D":
                before = _marker(tools, filename, *size, 0.4)
                after = _marker(tools, filename, *size, 3.0)
                if before[0] < 220 or before[1] > 35 or after[1] < 220 or after[0] > 35:
                    raise RuntimeError(f"Unexpected markers in the trimmed interval: {before}, {after}")
                properties["markers"] = [before, after]
        if size != expected[task] or downloaded["content_type"] != ("image/jpeg" if jpeg else "video/mp4"):
            raise RuntimeError(f"Unexpected media geometry or MIME type for {task}")
        receipts[task] = {**item, **downloaded, "download_path": str(filename), "properties": properties, "transfer": transfer}
    if receipts.keys() != expected.keys():
        raise RuntimeError(f"Missing outputs: {expected.keys() - receipts.keys()}")
    return receipts


def run(api, tools, source, output_dir):
    uploaded = api.upload("/sources", source, 201)
    upload = dict(api.last_observation)
    operations = api.request("GET", "/operations")
    body = workflow_body(uploaded["artifact_id"])
    accepted = api.post("/workflows", body)
    submitted = dict(api.last_observation)
    url = accepted["status_url"]
    transitions, final, polls = poll_workflow(api, url)
    artifacts = verify_downloads(api, tools, url, output_dir)
    tasks, attempts = {}, {}
    for task in final["tasks"]:
        task_id = task["task_id"]
        query = urlencode({"task_id": task_id})
        tasks[task_id] = api.request("GET", f"{url}/tasks?{query}")
        attempts[task_id] = api.request("GET", f"{url}/attempts?{query}")
    last_artifact_ns = max(item["transfer"]["received_ns"] for item in artifacts.values())
    last_nonterminal = next((poll["started_ns"] for poll in reversed(polls) if poll["status"] != "succeeded"), None)
    timing = {
        "upload_ns": upload["received_ns"] - upload["started_ns"],
        "submission_ns": submitted["received_ns"] - submitted["started_ns"],
        "submit_to_terminal_observed_ns": polls[-1]["received_ns"] - submitted["started_ns"],
        "accepted_to_terminal_observed_ns": polls[-1]["received_ns"] - submitted["received_ns"],
        "terminal_observation_window_ns": polls[-1]["received_ns"] - (last_nonterminal or submitted["started_ns"]),
        "poll_round_trip_total_ns": sum(poll["received_ns"] - poll["started_ns"] for poll in polls),
        "polls": polls, "upload": upload, "submission": submitted,
        "download_scope": "all five official outputs including intermediates",
        "download_window_ns": last_artifact_ns - min(item["transfer"]["started_ns"] for item in artifacts.values()),
        "upload_to_last_download_ns": last_artifact_ns - upload["started_ns"],
    }

    legacy = api.upload("/uploads", source, 200)
    legacy_url = f"/uploads/{legacy['upload_id']}/thumbnail"
    generated = api.request("POST", legacy_url)
    job = api.post("/jobs", {"upload_id": legacy["upload_id"]})
    job_status = api.request("GET", f"/jobs/{job['job_id']}")
    legacy_workflow = api.request("GET", f"/workflows/{job['job_id']}")
    legacy_task = api.request("GET", f"/workflows/{job['job_id']}/tasks?task_id=thumbnail")
    legacy_file = output_dir / "legacy-thumbnail.jpg"
    thumbnail_download = api.request("GET", legacy_url, download=legacy_file)
    thumbnail = inspect_jpeg(tools, legacy_file)
    if (job_status["status"] != "succeeded" or len(legacy_workflow["tasks"]) != 1
        or legacy_task["parameters"] != {"timestamp_seconds": 1} or thumbnail.codec != "mjpeg"
        or (thumbnail.width, thumbnail.height) != (1280, 720)):
        raise RuntimeError("Legacy thumbnail did not use the expected single-task production workflow")
    duplicate = api.request("POST", legacy_url, expected=409)
    return {
        "source": uploaded, "operations": operations, "submission": body, "accepted": accepted,
        "status_transitions": transitions, "workflow": final, "tasks": tasks, "attempts": attempts,
        "artifacts": artifacts, "client_timings": timing, "compatibility": {
            "upload": legacy, "thumbnail_response": generated, "job_response": job, "job_status": job_status,
            "workflow": legacy_workflow, "task": legacy_task, "duplicate": duplicate,
            "download": thumbnail_download | {"path": str(legacy_file), "size": [thumbnail.width, thumbnail.height]},
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    api = LocalAPI(args.url)
    args.output_dir.mkdir(parents=True, exist_ok=False)
    tools = MediaTools.from_environment()
    with TemporaryDirectory(prefix="mediaqueue-api-source-") as temporary:
        source = Path(temporary) / "source.mp4"
        generate_source(tools, WORKLOADS["moderate"], source)
        report = run(api, tools, source, args.output_dir.resolve())
    with (args.output_dir / "report.json").open("x") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    print(f"{report['workflow']['workflow_id']} succeeded. Report: {args.output_dir / 'report.json'}")


if __name__ == "__main__":
    main()
