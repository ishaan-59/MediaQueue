from concurrent.futures import ThreadPoolExecutor
from threading import Event

import psycopg
import pytest

from workflow_cli import run_poll_loop


def test_graceful_stop_finishes_active_iteration_without_another_claim():
    took_work = Event()
    release = Event()
    stop = Event()
    events = []

    def step():
        events.append("claimed")
        took_work.set()
        assert release.wait(5)
        events.append("recorded")
        return True

    with ThreadPoolExecutor(max_workers=1) as pool:
        run = pool.submit(run_poll_loop, step, stop.is_set, 0.1, drain=True)
        try:
            assert took_work.wait(5)
            stop.set()
            assert not run.done()
        finally:
            release.set()
        run.result(5)
    assert events == ["claimed", "recorded"]


def test_one_shot_poll_preserves_operational_errors():
    def fail():
        raise psycopg.OperationalError("PostgreSQL unavailable")

    with pytest.raises(psycopg.OperationalError):
        run_poll_loop(fail, lambda: False, 0.1, once=True)
