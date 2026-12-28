"""Local worker, recovery, and read-only diagnostics for MediaQueue workflows."""

import argparse
import json
import logging
import os
import signal
from collections.abc import Callable, Mapping
from dataclasses import asdict
from importlib import import_module
from pathlib import Path
from threading import TIMEOUT_MAX
from time import sleep

import psycopg

from artifact_storage import ArtifactStorage
from telemetry import span
from workflow_artifacts import bind_artifact_storage, reconcile_artifact_storage
from workflow_engine import (
    LeaseSettings, process_one_artifact_task, process_one_task, recover_expired_attempts, report_unavailable_tasks,
)


logger = logging.getLogger(__name__)


def run_poll_loop(
    step: Callable[[], object], stop_requested: Callable[[], bool], poll_seconds: float, *,
    drain: bool = False, once: bool = False,
) -> None:
    """Stop starting iterations when signaled. Let the active call finish and report its outcome."""
    while not stop_requested():
        try:
            with span("cli.poll") as timing:
                result = step()
                timing.set(result="work" if result else "empty")
        except psycopg.OperationalError:
            if once:
                raise
            logger.exception("PostgreSQL connection failed during an iteration")
            if not stop_requested():
                sleep(poll_seconds)
        else:
            if once:
                return
            if (not drain or not result) and not stop_requested():
                sleep(poll_seconds)


def _serve(step: Callable[[], object], args: argparse.Namespace, *, drain: bool = False) -> None:
    stopped = False

    def request_stop(signum, frame):
        # Signal handlers do not acquire threading locks.
        nonlocal stopped
        stopped = True

    previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        logger.info("Starting workflow %s", args.command)
        with span("cli.run", command=args.command, poll_seconds=args.poll_seconds):
            run_poll_loop(step, lambda: stopped, args.poll_seconds, drain=drain, once=args.once)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        logger.info("Stopped workflow %s", args.command)


def _registry(reference: str) -> dict:
    module_name, sep, member = reference.partition(":")
    if not sep or not module_name or not member.isidentifier():
        raise ValueError("Use a trusted Python registry in module:attribute form")
    try:
        registry = getattr(import_module(module_name), member)
    except (ImportError, AttributeError) as exc:
        raise ValueError(f"Cannot load registry {reference!r}") from exc
    if not isinstance(registry, Mapping) and callable(registry):
        registry = registry()
    if not isinstance(registry, Mapping):
        raise ValueError("A registry must be a mapping or a zero-argument factory returning one")
    return dict(registry)


def _interval(value: str) -> float:
    seconds = float(value)
    if not 0 < seconds <= TIMEOUT_MAX:
        raise argparse.ArgumentTypeError("Use a finite positive interval in seconds")
    return seconds


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    worker = commands.add_parser("worker", help="Run a workflow worker")
    recover = commands.add_parser("recover", help="Run independent lease recovery")
    unavailable = commands.add_parser("unavailable", help="Report queued work unmatched by a registry")
    for runner in (worker, recover):
        runner.add_argument("--poll-seconds", type=_interval, default=2.0)
        runner.add_argument("--once", action="store_true", help="Run one claim or recovery batch")
    for registry_command in (worker, unavailable):
        registry_command.add_argument("--queue", required=True, choices=("control", "artifact"))
        registry_command.add_argument("--registry", required=True, metavar="MODULE:ATTRIBUTE")
    worker.add_argument("--worker-id")
    worker.add_argument("--lease-seconds", type=_interval, default=30)
    worker.add_argument("--heartbeat-seconds", type=_interval, default=5)
    worker.add_argument("--storage-root", type=Path)
    recover.add_argument("--batch-size", type=int, default=100)
    for name, help_text in (
        ("bind-storage", "Bind or verify the canonical storage root while artifact writers are stopped"),
        ("reconcile", "Report source, output and orphan state without deleting files"),
    ):
        commands.add_parser(name, help=help_text).add_argument("--storage-root", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = _parser()
    args = parser.parse_args(argv)
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        parser.error("Set DATABASE_URL for the workflow catalog")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        if args.command == "bind-storage":
            namespace = bind_artifact_storage(database_url, ArtifactStorage(args.storage_root))
            print(namespace)
        elif args.command == "reconcile":
            report = reconcile_artifact_storage(database_url, ArtifactStorage(args.storage_root))
            print(json.dumps(asdict(report), default=str, indent=2))
        elif args.command == "recover":
            _serve(lambda: recover_expired_attempts(database_url, limit=args.batch_size), args)
        else:
            with span("cli.registry", command=args.command):
                registry = _registry(args.registry)
            artifact_queue = args.queue == "artifact"
            if not artifact_queue and not all(callable(handler) for handler in registry.values()):
                raise ValueError("Control registry entries must be callable")
            if args.command == "unavailable":
                tasks = report_unavailable_tasks(
                    database_url, control_operations=() if artifact_queue else registry.keys(),
                    artifact_operations=registry if artifact_queue else None, artifact_aware=artifact_queue,
                )
                print(json.dumps([asdict(task) for task in tasks], default=str, indent=2))
            else:
                settings = LeaseSettings(args.lease_seconds, args.heartbeat_seconds)
                if artifact_queue:
                    if args.storage_root is None:
                        raise ValueError("Artifact workers require --storage-root")
                    storage = ArtifactStorage(args.storage_root)
                    _serve(lambda: process_one_artifact_task(
                        database_url, storage, registry, worker_id=args.worker_id, settings=settings,
                    ), args, drain=True)
                else:
                    _serve(lambda: process_one_task(
                        database_url, registry, worker_id=args.worker_id, settings=settings,
                    ), args, drain=True)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
