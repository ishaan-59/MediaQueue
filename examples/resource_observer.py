"""Scoped, experiment-only resource samples for macOS and Linux."""

import json
import math
from collections import defaultdict
from datetime import UTC, datetime
from statistics import median
from threading import Event, Thread
from time import perf_counter_ns, thread_time_ns


class ResourceObserver:
    def __init__(self, path, roles, *, experiment_id, interval=0.25, sample_limit=3600):
        if not math.isfinite(interval) or interval < 0.05:
            raise ValueError("Sampling interval must be at least 0.05 seconds")
        self.path, self.roles, self.interval = path, roles, interval
        self.experiment_id, self.sample_limit = experiment_id, sample_limit
        self.stop = Event()
        self.summary = {"status": "unavailable", "samples": 0, "interval_seconds": interval}
        self.thread = None

    def __enter__(self):
        try:
            import psutil
        except ImportError:
            return self
        self.thread = Thread(target=self._sample, args=(psutil,), daemon=True, name="mediaqueue-resource-observer")
        self.thread.start()
        return self

    def __exit__(self, *exception):
        self.stop.set()
        if self.thread is not None:
            self.thread.join(timeout=4)
            if self.thread.is_alive():
                self.summary["status"] = "shutdown_timed_out"

    @staticmethod
    def _descendants(children_by_parent, root):
        found = []
        pending = list(children_by_parent[root.pid])
        seen = {root.pid}
        while pending:
            child = pending.pop()
            if child.pid not in seen:
                found.append(child)
                seen.add(child.pid)
                pending.extend(children_by_parent[child.pid])
        return found

    def _sample(self, psutil):
        def read(call):
            try:
                return call()
            except (psutil.Error, OSError, AttributeError, NotImplementedError):
                return None

        roots = {}
        for role, pid in self.roles.items():
            process = read(lambda: psutil.Process(pid))
            if process is not None:
                roots[role] = process
        previous = {}
        peaks = defaultdict(int)
        maximum_sample_ns = 0
        intervals = []
        last_sample_ns = None
        started = perf_counter_ns()
        cpu_started = read(thread_time_ns)
        try:
            with self.path.open("x") as stream:
                while not self.stop.is_set() and self.summary["samples"] < self.sample_limit:
                    now = perf_counter_ns()
                    if last_sample_ns is not None:
                        intervals.append(now - last_sample_ns)
                    last_sample_ns = now
                    entries, current, seen = [], {}, set()
                    children_by_parent = defaultdict(list)
                    for process in psutil.process_iter(("ppid",), ad_value=None):
                        parent_pid = process.info["ppid"]
                        if parent_pid is not None:
                            children_by_parent[parent_pid].append(process)
                    for role, root in roots.items():
                        if not read(root.is_running):
                            continue
                        children = self._descendants(children_by_parent, root)
                        for process in [root, *children]:
                            if process.pid in seen:
                                continue
                            seen.add(process.pid)
                            child_name = read(process.name) if process is not root else None
                            label = (
                                role
                                if process is root
                                else child_name if child_name in ("ffmpeg", "ffprobe") else role + "_child"
                            )
                            with process.oneshot():
                                birth = read(process.create_time)
                                cpu = read(process.cpu_times)
                                memory = read(process.memory_info)
                                threads = read(process.num_threads)
                                io = read(lambda: process.io_counters())
                            if birth is None:
                                continue
                            key = process.pid, birth
                            seconds = cpu.user + cpu.system if cpu else None
                            cpu_percent = None
                            if seconds is not None:
                                if key in previous and seconds >= previous[key][0] and now > previous[key][1]:
                                    cpu_percent = 100 * (seconds - previous[key][0]) / ((now - previous[key][1]) / 1e9)
                                current[key] = seconds, now
                            rss = memory.rss if memory else None
                            if rss is not None:
                                peaks[label] = max(peaks[label], rss)
                            entries.append(
                                {
                                    "role": label,
                                    "pid": process.pid,
                                    "created_epoch_seconds": birth,
                                    "cpu_seconds": seconds,
                                    "cpu_percent_one_core": cpu_percent,
                                    "rss_bytes": rss,
                                    "threads": threads,
                                    "active_descendants_observed": len(children) if process is root else None,
                                    "read_bytes": io.read_bytes if io else None,
                                    "write_bytes": io.write_bytes if io else None,
                                }
                            )
                    previous = current
                    available = read(psutil.virtual_memory)
                    swap = read(psutil.swap_memory)
                    disk = read(psutil.disk_io_counters)
                    stream.write(
                        json.dumps(
                            {
                                "schema_version": 1,
                                "experiment_id": str(self.experiment_id),
                                "at": datetime.now(UTC).isoformat(),
                                "observer_elapsed_ns": now - started,
                                "processes": entries,
                                "system_available_bytes": available.available if available else None,
                                "system_swap_used_bytes": swap.used if swap else None,
                                "system_swap_in_bytes": swap.sin if swap else None,
                                "system_swap_out_bytes": swap.sout if swap else None,
                                "system_disk_read_bytes": disk.read_bytes if disk else None,
                                "system_disk_write_bytes": disk.write_bytes if disk else None,
                            }
                        )
                        + "\n"
                    )
                    stream.flush()
                    self.summary["samples"] += 1
                    maximum_sample_ns = max(maximum_sample_ns, perf_counter_ns() - now)
                    self.stop.wait(self.interval)
            cpu_ended = read(thread_time_ns)
            self.summary.update(
                status="complete" if self.stop.is_set() else "sample_limit",
                peak_observed_rss_bytes_by_role=dict(peaks),
                max_sampler_iteration_ns=maximum_sample_ns,
                actual_sample_interval_ns={
                    "median": median(intervals), "min": min(intervals), "max": max(intervals)
                } if intervals else None,
                observer_elapsed_ns=perf_counter_ns() - started,
                observer_thread_cpu_ns=cpu_ended - cpu_started if cpu_ended is not None and cpu_started is not None else None,
            )
        except (OSError, psutil.Error):
            self.summary["status"] = "sample_failed"
