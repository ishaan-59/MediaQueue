"""Optional, bounded process-local timing. PostgreSQL owns workflow state."""

import atexit
import json
import logging
import math
import os
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import perf_counter_ns
from uuid import UUID, uuid4


SCHEMA_VERSION = 1
CONTEXT_KEYS = frozenset(
    {
        "request_id",
        "workflow_id",
        "task_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
        "operation",
        "contract_revision",
        "contract_fingerprint",
        "artifact_id",
        "subprocess_pid",
    }
)
logger = logging.getLogger(__name__)
_current = ContextVar("telemetry_span", default=None)
_override = ContextVar("telemetry_recorder", default=None)
_configuration_lock = Lock()
_process_recorder = (None, None)


def _utc():
    return datetime.now(UTC).isoformat()


def _bounded(values):
    result = {}
    for key, value in list(values.items())[:48]:
        if value is None or type(value) in (bool, int) or type(value) is float and math.isfinite(value):
            result[key] = value
        elif isinstance(value, (str, UUID)):
            result[key] = str(value)[:256]
        elif isinstance(value, datetime) and value.tzinfo is not None:
            result[key] = value.astimezone(UTC).isoformat()
    return result


def _warn(message):
    try:
        logger.warning(message)
    except Exception:
        pass


class Recorder:
    """A single-process writer. Call close to drain it after producers stop."""

    def __init__(
        self,
        directory,
        *,
        experiment_id=None,
        role="process",
        mode="basic",
        capacity=1024,
        idle_every=16,
        max_bytes=32 * 1024**2,
    ):
        self.identity = {
            "schema_version": SCHEMA_VERSION,
            "experiment_id": str(experiment_id) if experiment_id else None,
            "process_id": uuid4().hex,
            "pid": os.getpid(),
            "role": role[:32],
        }
        self.mode = mode
        self.idle_every = max(1, idle_every)
        self.max_bytes = max(4096, max_bytes)
        self.path = Path(directory) / f"trace-{self.identity['pid']}-{self.identity['process_id']}.jsonl"
        self.queue = Queue(maxsize=max(1, capacity))
        self.stop = Event()
        self.lock = Lock()
        self.counts = dict(written=0, dropped_queue=0, dropped_sink=0, sampled_out=0)
        self.idle_counts = {}
        self.failed = False
        self.overflow = Event()
        self.writer = Thread(target=self._write, name="mediaqueue-telemetry", daemon=True)
        self.writer.start()

    def emit(self, event, *, idle=False):
        overflow = False
        with self.lock:
            if idle:
                name = event["name"]
                count = self.idle_counts.get(name, 0)
                self.idle_counts[name] = count + 1
                if count % self.idle_every:
                    self.counts["sampled_out"] += 1
                    return
            if self.failed or self.stop.is_set():
                self.counts["dropped_sink"] += 1
                return
            try:
                self.queue.put_nowait(event)
            except Full:
                self.counts["dropped_queue"] += 1
                overflow = self.counts["dropped_queue"] == 1
        if overflow:
            # Only the writer performs logging or filesystem I/O.
            self.overflow.set()

    def _write(self):
        size = 0
        warned = False
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as stream:
                while not self.stop.is_set() or not self.queue.empty():
                    try:
                        event = self.queue.get(timeout=0.05)
                    except Empty:
                        continue
                    if self.overflow.is_set() and not warned:
                        _warn("MediaQueue telemetry queue is full; timing observations were dropped")
                        warned = True
                    line = self._line(event)
                    if size + len(line) > self.max_bytes - 1024:
                        if not self.failed:
                            _warn("MediaQueue telemetry file limit reached; timing observations were dropped")
                        with self.lock:
                            self.failed = True
                            self.counts["dropped_sink"] += 1
                        continue
                    try:
                        stream.write(line)
                        stream.flush()
                    except OSError:
                        with self.lock:
                            self.counts["dropped_sink"] += 1
                        raise
                    size += len(line)
                    with self.lock:
                        self.counts["written"] += 1
                stream.write(self._line({"kind": "summary", "at": _utc(), "counts": self.counts}))
        except Exception:
            with self.lock:
                self.failed = True
                self.counts["dropped_sink"] += self.queue.qsize()
            _warn("MediaQueue telemetry destination failed; timing observations may be incomplete")

    def _line(self, event):
        return (json.dumps(self.identity | event, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")

    def close(self):
        self.stop.set()
        self.writer.join(timeout=3)
        if self.writer.is_alive():
            _warn("MediaQueue telemetry shutdown deadline reached; timing observations may be incomplete")


def _configure():
    directory = os.environ.get("MEDIAQUEUE_TELEMETRY_DIR")
    mode = os.environ.get("MEDIAQUEUE_TELEMETRY_MODE", "basic")
    if not directory or mode == "off":
        return None
    try:
        if mode not in ("basic", "detail"):
            raise ValueError
        experiment = os.environ.get("MEDIAQUEUE_EXPERIMENT_ID")
        recorder = Recorder(
            directory,
            experiment_id=UUID(experiment) if experiment else None,
            role=os.environ.get("MEDIAQUEUE_TELEMETRY_ROLE", "process"),
            mode=mode,
            idle_every=int(os.environ.get("MEDIAQUEUE_TELEMETRY_IDLE_EVERY", "16")),
            max_bytes=int(os.environ.get("MEDIAQUEUE_TELEMETRY_MAX_BYTES", str(32 * 1024**2))),
        )
    except Exception:
        _warn("MediaQueue telemetry configuration could not be initialized")
        return None
    atexit.register(recorder.close)
    return recorder


def recorder():
    global _process_recorder
    override = _override.get()
    if override is not None:
        return override[0]
    pid = os.getpid()
    if _process_recorder[0] != pid:
        with _configuration_lock:
            if _process_recorder[0] != pid:
                _process_recorder = pid, _configure()
    return _process_recorder[1]


def close_process_recorder():
    global _process_recorder
    with _configuration_lock:
        pid, current = _process_recorder
        _process_recorder = None, None
    if pid == os.getpid() and current is not None:
        current.close()


@contextmanager
def use_recorder(active):
    token = _override.set((active,))
    try:
        yield
    finally:
        _override.reset(token)


class _Disabled:
    enabled = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def set(self, **values):
        pass

    bind = set

    def phase(self, name):
        return nullcontext()

    def stamp(self):
        return None

    def elapsed(self, name, started):
        pass


_DISABLED = _Disabled()


class Span:
    enabled = True

    def __init__(self, destination, name, values):
        self.destination, self.name = destination, name
        self.labels = {key: value for key, value in values.items() if key in CONTEXT_KEYS}
        self.attributes = {key: value for key, value in values.items() if key not in CONTEXT_KEYS}
        self.span_id = uuid4().hex

    def __enter__(self):
        parent = _current.get()
        self.parent_id = parent.span_id if parent else None
        self.context = (parent.context if parent else {}) | self.labels
        self.start_ns, self.started_at = perf_counter_ns(), _utc()
        self.token = _current.set(self)
        return self

    def bind(self, **values):
        self.context.update({key: value for key, value in values.items() if key in CONTEXT_KEYS})

    def set(self, **values):
        self.attributes.update(values)

    def stamp(self):
        return perf_counter_ns()

    def elapsed(self, name, started):
        if started is not None:
            self.attributes[name] = perf_counter_ns() - started

    @contextmanager
    def phase(self, name):
        started = self.stamp()
        try:
            yield
        finally:
            self.elapsed(name, started)

    def __exit__(self, exc_type, exc, traceback):
        end_ns = perf_counter_ns()
        _current.reset(self.token)
        try:
            attributes = _bounded(self.attributes)
            if exc_type is not None:
                attributes["error_type"] = exc_type.__name__[:128]
            self.destination.emit(
                {
                    "kind": "span",
                    "name": self.name,
                    "span_id": self.span_id,
                    "parent_span_id": self.parent_id,
                    "started_at": self.started_at,
                    "ended_at": _utc(),
                    "start_ns": self.start_ns,
                    "duration_ns": end_ns - self.start_ns,
                    "outcome": "error" if exc_type else "ok",
                    "context": _bounded(self.context),
                    "attributes": attributes,
                },
                idle=exc_type is None and attributes.get("result") in ("empty", "renewed"),
            )
        except Exception:
            _warn("MediaQueue could not record a timing observation")
        return False


def span(name, *, detail=False, **values):
    active = recorder()
    if active is None or detail and active.mode != "detail":
        return _DISABLED
    return Span(active, name, values)


@contextmanager
def transaction(connection, observation):
    """Observe the driver's exit/acknowledgment without interfering with it."""
    exiting = None
    with observation.phase("transaction_ns"):
        try:
            with connection as conn:
                yield conn
                exiting = observation.stamp()
        except BaseException:
            observation.elapsed("driver_exit_ns", exiting)
            observation.set(transaction_outcome="commit_unacknowledged" if exiting is not None else "body_failed")
            raise
        else:
            observation.elapsed("driver_exit_ns", exiting)
            observation.set(transaction_outcome="acknowledged")
