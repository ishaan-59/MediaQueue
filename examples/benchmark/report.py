"""Derive CSV and JSON summaries from the immutable per-trial result records."""

import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import mean, median, quantiles, stdev

from performance import json_value, longest_path
from workflow import Task, Workflow

from .plan import atomic_output, manifest_trials, output_lock, read_json, read_trial, write_json


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def statistics(values):
    data = [value for value in values if _number(value)]
    if not data:
        return dict(n=0, mean=None, median=None, sample_sd=None, min=None, max=None, q1=None, q3=None, iqr=None)
    q1, _, q3 = quantiles(data, n=4, method="inclusive") if len(data) > 1 else (None, None, None)
    return dict(
        n=len(data),
        mean=mean(data),
        median=median(data),
        sample_sd=stdev(data) if len(data) > 1 else None,
        min=min(data),
        max=max(data),
        q1=q1,
        q3=q3,
        iqr=q3 - q1 if q1 is not None else None,
    )


def _clean_weighted_trials(rows):
    serial = defaultdict(lambda: defaultdict(list))
    for row in rows:
        trial = row["trial"]
        if (
            row["status"] == "succeeded"
            and trial["phase"] == "measured"
            and trial["group"] == "primary"
            and trial["workers"] == 1
            and row["lifecycle"]["analysis"]["reason"] is None
        ):
            for task in row["lifecycle"]["tasks"]:
                weight = task["attempts"][0]["ledger_duration_seconds"]
                if _number(weight):
                    serial[trial["profile"]][task["task_id"]].append(weight)
    return {profile: {task: median(samples) for task, samples in items.items()} for profile, items in serial.items()}


def _serial_bounds(rows):
    weights_by_profile = _clean_weighted_trials(rows)
    for row in rows:
        trial = row["trial"]
        if trial["group"] != "primary" or row["status"] != "succeeded":
            continue
        ledger = row["lifecycle"]
        weights = weights_by_profile.get(trial["profile"])
        if not weights or ledger["analysis"]["reason"] is not None:
            continue
        graph = Workflow(
            Task(task["task_id"], task["operation"], tuple(task["dependencies"])) for task in ledger["tasks"]
        )
        path = longest_path(graph, weights)
        if path["seconds"] is not None:
            row["serial_reference"] = {
                "median_one_worker_attempt_weights_seconds": weights,
                "critical_path": path,
                "bound_seconds": max(path["seconds"], sum(weights.values()) / trial["workers"]),
            }


def trial_metrics(row):
    values = {name: value for name, value in row["timings"].items() if name.endswith("_seconds")}
    for name in (
        "managed_logical_bytes",
        "upload_bytes",
        "download_bytes",
        "aggregate_occupancy",
        "completed_tasks_per_engine_second",
    ):
        if name in row:
            values[name] = row[name]
    trace = row.get("telemetry", {})
    for name in ("trace_bytes", "span_count", "sampled_out", "dropped_queue", "dropped_sink", "invalid_records"):
        if name in trace:
            values[name] = trace[name]
    analysis = row.get("lifecycle", {}).get("analysis", {})
    if analysis.get("critical_path"):
        values.update(
            critical_path_seconds=analysis["critical_path"]["seconds"],
            fixed_weight_bound_seconds=analysis["ideal_fixed_weight_bound_seconds"],
            total_work_seconds=analysis["total_ledger_work_seconds"],
            **analysis["attempt_overlap"],
        )
        makespan = row["timings"].get("database_seconds")
        if makespan:
            for index in range(row["trial"]["workers"]):
                worker = f"media-{index}"
                values[f"occupancy_{worker}"] = analysis["worker_busy_union_seconds"].get(worker, 0) / makespan
    if "serial_reference" in row:
        values["serial_bound_seconds"] = row["serial_reference"]["bound_seconds"]
    sample = row.get("resources", {})
    for name in ("samples", "max_sampler_iteration_ns", "observer_thread_cpu_ns", "observer_elapsed_ns"):
        if name in sample:
            values[name] = sample[name]
    if sample.get("actual_sample_interval_ns"):
        values["sample_interval_median_ns"] = sample["actual_sample_interval_ns"]["median"]
    peaks = sample.get("peak_observed_rss_bytes_by_role", {})
    for role in ("ffmpeg", "ffprobe", "postgresql", "recovery"):
        if role in peaks:
            values[f"peak_rss_{role}_bytes"] = peaks[role]
    workers = [value for name, value in peaks.items() if name.startswith("media-") and not name.endswith("_child")]
    if workers:
        values["peak_rss_single_worker_bytes"] = max(workers)
    return values


def _key(trial):
    return (trial["group"], trial["profile"], trial["workers"], trial["path"], trial["mode"])


def _label(key):
    return dict(zip(("experiment", "profile", "workers", "path", "mode"), key, strict=True))


def _configuration_results(planned, rows):
    grouped = defaultdict(list)
    expected = defaultdict(list)
    for trial in planned:
        expected[_key(trial)].append(trial)
    for row in rows:
        grouped[_key(row["trial"])].append(row)
    entries = {}
    for key, plan in expected.items():
        measured = [row for row in grouped[key] if row["trial"]["phase"] == "measured"]
        successful = [row for row in measured if row["status"] == "succeeded"]
        metrics = defaultdict(list)
        for row in successful:
            for name, value in trial_metrics(row).items():
                metrics[name].append(value)
        entries[key] = _label(key) | {
            "warmups_planned": sum(trial["phase"] == "warmup" for trial in plan),
            "warmups_completed": sum(row["trial"]["phase"] == "warmup" for row in grouped[key]),
            "warmups_failed": sum(
                row["trial"]["phase"] == "warmup" and row["status"] == "failed" for row in grouped[key]
            ),
            "measured_planned": sum(trial["phase"] == "measured" for trial in plan),
            "completed": len(measured),
            "successful": len(successful),
            "failed": len(measured) - len(successful),
            "incomplete_telemetry": sum(row.get("telemetry", {}).get("status") == "incomplete" for row in measured),
            "metrics": {name: statistics(values) for name, values in sorted(metrics.items())},
        }
    for key, entry in entries.items():
        group, profile, _, path, mode = key
        if group in ("primary", "http", "overhead"):
            baseline = entries.get((group, profile, 1, path, "off" if group == "overhead" else mode), {})
            for metric in ("database_seconds", "driver_seconds"):
                comparison = baseline.get("metrics", {}).get(metric, {})
                actual = entry["metrics"].get(metric, {})
                base_median, actual_median = comparison.get("median"), actual.get("median")
                if base_median and actual_median:
                    if group == "overhead":
                        entry[f"{metric}_median_delta_vs_off"] = actual_median - base_median
                        entry[f"{metric}_mean_delta_vs_off"] = actual["mean"] - comparison["mean"]
                    else:
                        entry[f"{metric}_median_speedup"] = base_median / actual_median
    return list(entries.values())


def _stage_results(rows):
    values = defaultdict(list)
    for row in rows:
        if row["status"] != "succeeded" or row["trial"]["phase"] != "measured":
            continue
        key = _key(row["trial"])
        sealed = row.get("telemetry", {}).get("status") == "sealed"
        aggregate = defaultdict(list)
        for task in row.get("stage_tasks", []):
            for stage, seconds in task["seconds"].items():
                if not sealed and stage not in ("dependency_wait", "ready_queue_wait"):
                    seconds = None
                values[(*key, task["task_id"], stage)].append(seconds)
                aggregate[stage].append(seconds)
        for stage, observations in aggregate.items():
            values[(*key, "aggregate_task_work", stage)].append(
                sum(observations) if all(_number(value) for value in observations) else None
            )
        if sealed:
            for stage, seconds in row.get("stage_http", {}).items():
                values[(*key, "aggregate_request_time", stage)].append(seconds)
    return [
        _label(key[:-2]) | {"scope": key[-2], "stage": key[-1], "unit": "seconds"} | statistics(seconds)
        for key, seconds in sorted(values.items())
    ]


def _csv(path, columns, rows):
    with atomic_output(path) as output:
        writer = csv.DictWriter(output, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def _resource_values(output, row):
    path = output / row["run_path"] / "resources.jsonl"
    if not path.is_file():
        return {"status": "unavailable"}
    samples, invalid = [], 0
    with path.open() as stream:
        for line in stream:
            try:
                sample = json.loads(line)
            except ValueError:
                invalid += 1
                continue
            if (
                isinstance(sample, dict)
                and sample.get("schema_version") == 1
                and sample.get("experiment_id") == row["experiment_id"]
                and isinstance(sample.get("processes"), list)
            ):
                samples.append(sample)
            else:
                invalid += 1
    if invalid or not samples:
        return {"status": "invalid" if invalid else "unavailable", "invalid_sample_records": invalid}
    statistics_by_role = {}
    groups = defaultdict(list)
    by_identity = defaultdict(list)
    max_active = defaultdict(int)
    for item in samples:
        active = defaultdict(int)
        for process in item["processes"]:
            role = process["role"]
            active[role] += 1
            groups[role].append(process)
            by_identity[(role, process["pid"], process["created_epoch_seconds"])].append(process)
        for role, count in active.items():
            max_active[role] = max(max_active[role], count)

    def observed_field(series, key, aggregate):
        values = [p[key] for p in series if p[key] is not None]
        return aggregate(values) if values else None

    def delta(series, key):
        values = [p[key] for p in series if p[key] is not None]
        return values[-1] - values[0] if len(values) >= 2 and values[-1] >= values[0] else None

    def process_delta(role, key):
        values = [
            value
            for identity, series in by_identity.items()
            if identity[0] == role and (value := delta(series, key)) is not None
        ]
        return sum(values) if values else None

    for role, series in sorted(groups.items()):
        statistics_by_role[role] = {
            "max_observed_processes": max_active[role],
            "peak_cpu_percent_one_core": observed_field(series, "cpu_percent_one_core", max),
            "sampled_cpu_delta_seconds": process_delta(role, "cpu_seconds"),
            "peak_single_process_rss_bytes": observed_field(series, "rss_bytes", max),
            "peak_single_process_threads": observed_field(series, "threads", max),
            "sampled_read_delta_bytes": process_delta(role, "read_bytes"),
            "sampled_write_delta_bytes": process_delta(role, "write_bytes"),
        }
    return {
        "status": row.get("resources", {}).get("status", "unavailable"),
        "roles": statistics_by_role,
        "host": {
            "available_bytes_min": observed_field(samples, "system_available_bytes", min),
            "swap_used_bytes_peak": observed_field(samples, "system_swap_used_bytes", max),
            "swap_in_delta_bytes": delta(samples, "system_swap_in_bytes"),
            "swap_out_delta_bytes": delta(samples, "system_swap_out_bytes"),
            "disk_read_delta_bytes": delta(samples, "system_disk_read_bytes"),
            "disk_write_delta_bytes": delta(samples, "system_disk_write_bytes"),
        },
    }


def _resource_rows(output, rows):
    for row in rows:
        if row["trial"]["group"] != "resources":
            continue
        values = _resource_values(output, row)
        row["resource_observations"] = values
        tags = _label(_key(row["trial"])) | {
            "experiment_id": row["experiment_id"],
            "repetition": row["trial"]["repetition"],
            "status": values["status"],
        }
        if "invalid_sample_records" in values:
            yield tags | {
                "role": "experiment",
                "metric": "invalid_sample_records",
                "value": values["invalid_sample_records"],
            }
        for role, fields in values.get("roles", {}).items():
            for metric, value in fields.items():
                yield tags | {"role": role, "metric": metric, "value": value}
        for metric, value in values.get("host", {}).items():
            yield tags | {"role": "host", "metric": metric, "value": value}
        for metric, value in trial_metrics(row).items():
            if metric.startswith(("observer_", "sample_", "max_sampler_")) or metric in (
                "samples",
                "managed_logical_bytes",
            ):
                yield tags | {"role": "experiment", "metric": metric, "value": value}


def summarize(output):
    manifest = read_json(output / "manifest.json")
    schedule = manifest_trials(manifest)
    planned = manifest["trials"]
    rows = [row for trial in schedule if (row := read_trial(output, trial, suite_id=manifest["suite_id"])) is not None]
    if len({row["experiment_id"] for row in rows}) != len(rows):
        raise ValueError("Saved trial results reuse an experiment identity")
    _serial_bounds(rows)
    resource_rows = list(_resource_rows(output, rows))
    groups = _configuration_results(planned, rows)
    stages = _stage_results(rows)
    with atomic_output(output / "trials.jsonl") as stream:
        for row in rows:
            stream.write(json.dumps(row, default=json_value, allow_nan=False) + "\n")
    write_json(
        output / "summary.json",
        {
            "schema_version": manifest["schema_version"],
            "suite_id": manifest["suite_id"],
            "configurations": groups,
            "planned": len(schedule),
            "completed": len(rows),
        },
    )
    comparisons = (
        "database_seconds_median_speedup",
        "driver_seconds_median_speedup",
        "database_seconds_mean_delta_vs_off",
        "database_seconds_median_delta_vs_off",
        "driver_seconds_mean_delta_vs_off",
        "driver_seconds_median_delta_vs_off",
    )
    columns = list(_label((None,) * 5)) + [
        "warmups_planned",
        "warmups_completed",
        "warmups_failed",
        "measured_planned",
        "completed",
        "successful",
        "failed",
        "incomplete_telemetry",
        *comparisons,
        "metric",
        *statistics([]),
    ]
    summary_rows = []
    for group in groups:
        labels = {key: value for key, value in group.items() if key != "metrics"}
        for name, stats in (group["metrics"] or {"": statistics([])}).items():
            summary_rows.append(labels | {"metric": name} | stats)
    _csv(output / "summary.csv", columns, summary_rows)
    _csv(output / "stage_summary.csv", [*list(_label((None,) * 5)), "scope", "stage", "unit", *statistics([])], stages)
    _csv(
        output / "resource_summary.csv",
        [*list(_label((None,) * 5)), "experiment_id", "repetition", "status", "role", "metric", "value"],
        resource_rows,
    )
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", type=Path)
    output = parser.parse_args().output_dir
    with output_lock(output):
        rows = summarize(output)
    print(f"Summarized {len(rows)} completed trial records in {output}")


if __name__ == "__main__":
    main()
