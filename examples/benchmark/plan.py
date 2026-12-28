"""Trial ordering and a resumable, single-writer result directory."""

import fcntl
import json
import os
import random
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID, uuid4

from examples.media_workload import WORKLOADS
from performance import json_value


VERSION = 1
GROUPS = ("primary", "references", "http", "overhead", "resources")
WORKERS = (1, 2, 4)
MODES = ("off", "basic", "detail")


@dataclass(frozen=True)
class Config:
    groups: tuple = GROUPS
    profiles: tuple = tuple(WORKLOADS)
    workers: tuple = WORKERS
    warmups: int = 2
    repetitions: int = 10
    resource_repetitions: int = 3
    seed: int = 703
    smoke: bool = False

    def __post_init__(self):
        for selection, supported in ((self.groups, GROUPS), (self.profiles, WORKLOADS), (self.workers, WORKERS)):
            if (
                not selection
                or len(set(selection)) != len(selection)
                or any(item not in supported for item in selection)
            ):
                raise ValueError("Choose nonempty, distinct supported groups, workloads and worker counts")
        for value, minimum in ((self.warmups, 0), (self.repetitions, 1), (self.resource_repetitions, 1)):
            if type(value) is not int or not minimum <= value <= 100:
                raise ValueError("Use 0–100 warm-ups and 1–100 repetitions")
        if type(self.seed) is not int:
            raise ValueError("The ordering seed must be an integer")


@dataclass(frozen=True)
class Trial:
    order: int
    group: str
    profile: str
    workers: int
    mode: str
    path: str
    phase: str
    repetition: int

    @property
    def key(self):
        return f"{self.order:03d}-{self.group}-{self.profile}-w{self.workers}-{self.path}-{self.mode}-{self.phase}-{self.repetition}"


def trial_plan(config):
    grid = {
        "primary": [(profile, workers, "basic", "engine") for profile in config.profiles for workers in config.workers],
        "references": [("moderate", 1, "off", path) for path in ("direct", "handler")],
        "http": [("moderate", workers, "basic", "http") for workers in (1, 2)],
        "overhead": [("light", 1, mode, "engine") for mode in MODES],
        "resources": [("moderate", w, "basic", "engine") for w in WORKERS] + [("representative", 2, "basic", "engine")],
    }
    if config.smoke:
        grid["primary"] = [("light", workers, "basic", "engine") for workers in (1, 2)]
        grid["resources"] = grid["resources"][:1]
    rng = random.Random(config.seed)
    trials = []
    for group in config.groups:
        resource = group == "resources"
        warmups = 0 if resource or config.smoke else config.warmups
        repeats = 1 if config.smoke else config.resource_repetitions if resource else config.repetitions
        for phase, count in (("warmup", warmups), ("measured", repeats)):
            for repetition in range(1, count + 1):
                block = grid[group].copy()
                rng.shuffle(block)
                trials.extend(Trial(len(trials) + 1, group, *cell, phase, repetition) for cell in block)
    return trials


def read_json(path):
    with path.open() as stream:
        return json.load(stream)


@contextmanager
def atomic_output(path):
    temporary = None
    try:
        with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            yield stream
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def write_json(path, data):
    with atomic_output(path) as stream:
        json.dump(data, stream, default=json_value, indent=2, allow_nan=False)
        stream.write("\n")


@contextmanager
def output_lock(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / ".lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("The benchmark output directory is already in use") from exc
        yield


def manifest_trials(manifest):
    if manifest.get("schema_version") != VERSION or manifest.get("research_configuration") != "software-only":
        raise ValueError("Unsupported benchmark manifest")
    UUID(manifest["suite_id"])
    config = Config(**manifest["configuration"])
    planned = trial_plan(config)
    if [asdict(trial) for trial in planned] != manifest["trials"]:
        raise ValueError("Manifest trial order does not match its configuration and seed")
    return planned


def trial_result_path(output, trial):
    return output / "trials" / trial.key / "result.json"


def start_trial(output, trial):
    execution_id = uuid4()
    directory = trial_result_path(output, trial).parent / str(execution_id)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    return execution_id, directory


def read_trial(output, trial, *, suite_id=None):
    path = trial_result_path(output, trial)
    if not path.exists():
        return None
    row = read_json(path)
    if (
        row.get("schema_version") != VERSION
        or row.get("trial") != asdict(trial)
        or row.get("status") not in ("succeeded", "failed")
        or (suite_id is not None and row.get("suite_id") != suite_id)
    ):
        raise ValueError(f"Invalid saved trial result for {trial.key}")
    UUID(row["experiment_id"])
    return row


def finish_trial(output, trial, result):
    path = trial_result_path(output, trial)
    if path.exists():
        raise ValueError(f"Trial already recorded: {trial.key}")
    write_json(path, result)
