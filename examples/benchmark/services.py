"""Run only experiment-owned copies of the existing service entry points."""

import re
import signal
import subprocess
import sys
from contextlib import contextmanager
from time import monotonic

import psutil

from examples.parallel_media_workflow import ROOT, wait_for


class Services:
    def __init__(self, directory, env, database, storage):
        self.directory, self.env, self.database, self.storage = directory, env, database, storage
        self.processes = {}
        self.roles = {}
        self.clean_shutdown = True
        self.descendant_inventory_available = True
        self.url = None

    def start(self, name, role, arguments):
        log = self.directory / f"{name}.log"
        with log.open("x") as stream:
            process = subprocess.Popen(
                [sys.executable, *arguments],
                cwd=ROOT,
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env=self.env
                | {
                    "DATABASE_URL": self.database,
                    "MEDIAQUEUE_STORAGE_ROOT": str(self.storage.root),
                    "MEDIAQUEUE_TELEMETRY_ROLE": role,
                },
            )
        self.processes[name] = process, log
        self.roles[name] = process.pid

    def check_alive(self):
        for name, (process, _) in self.processes.items():
            code = process.poll()
            if code is not None:
                self.clean_shutdown = False
                raise RuntimeError(f"Benchmark service {name} exited with status {code}")

    def ready(self):
        self.check_alive()
        for name, (_, log) in self.processes.items():
            content = log.read_text(errors="replace")
            if name == "api":
                port = re.search(r"Uvicorn running on http://127\.0\.0\.1:(\d+)", content)
                if port is None:
                    return False
                self.url = f"http://127.0.0.1:{port[1]}"
            else:
                command = "recover" if name == "recovery" else "worker"
                if f"Starting workflow {command}" not in content:
                    return False
        return True

    def stop(self, grace_seconds=45):
        # Inspect only known subprocess trees, after the timed window. psutil
        # retains creation times and checks PID reuse before sending signals.
        descendants = {}
        for process, _ in self.processes.values():
            if process.poll() is not None:
                self.clean_shutdown = False
                continue
            try:
                for child in psutil.Process(process.pid).children(recursive=True):
                    descendants[child.pid] = child
            except (psutil.Error, OSError):
                self.descendant_inventory_available = False
            try:
                process.terminate()
            except ProcessLookupError:
                self.clean_shutdown = False

        deadline = monotonic() + grace_seconds
        for process, _ in self.processes.values():
            try:
                code = process.wait(timeout=max(0, deadline - monotonic()))
                if code not in (0, -signal.SIGTERM):
                    self.clean_shutdown = False
            except subprocess.TimeoutExpired:
                self.clean_shutdown = False
                process.kill()
                process.wait(timeout=5)
        _, survivors = psutil.wait_procs(descendants.values(), timeout=1)
        for child in survivors:
            self.clean_shutdown = False
            try:
                child.kill()
            except psutil.Error:
                pass
        if survivors:
            psutil.wait_procs(survivors, timeout=5)


@contextmanager
def services(owned, workers, *, api, controls):
    try:
        owned.start(
            "recovery",
            "recovery",
            [
                "-m",
                "workflow_cli",
                "recover",
                "--poll-seconds",
                str(controls["recovery_poll_seconds"]),
                "--batch-size",
                str(controls["recovery_batch_size"]),
            ],
        )
        for index in range(workers):
            worker_id = f"media-{index}"
            owned.start(
                worker_id,
                "worker",
                [
                    "-m",
                    "workflow_cli",
                    "worker",
                    "--queue",
                    "artifact",
                    "--registry",
                    "media.operations:create_operations",
                    "--storage-root",
                    str(owned.storage.root),
                    "--worker-id",
                    worker_id,
                    "--poll-seconds",
                    str(controls["worker_poll_seconds"]),
                    "--lease-seconds",
                    str(controls["lease_seconds"]),
                    "--heartbeat-seconds",
                    str(controls["heartbeat_seconds"]),
                ],
            )
        if api:
            owned.start("api", "api", ["-m", "uvicorn", "main:app", "--host", "127.0.0.1", "--port", "0"])
        wait_for(owned.ready, "benchmark service startup", timeout=45)
        yield owned
    finally:
        owned.stop()
