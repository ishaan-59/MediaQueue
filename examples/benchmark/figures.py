"""Generate publication-style PNGs from the benchmark's machine-readable results."""

import argparse
import json
import os
from pathlib import Path
from statistics import median, quantiles


PROFILES = ("light", "moderate", "representative")
PROFILE_LABELS = ("Lightweight", "Moderate", "Representative")
COLORS = ("#1f607a", "#b34f2a", "#584a91")
WORKERS = (1, 2, 4)


def _observations(rows, group, *, profile=None, workers=None, mode=None, path=None):
    return [
        row
        for row in rows
        if row["trial"]["phase"] == "measured"
        and row["status"] == "succeeded"
        and row["trial"]["group"] == group
        and (profile is None or row["trial"]["profile"] == profile)
        and (workers is None or row["trial"]["workers"] == workers)
        and (mode is None or row["trial"]["mode"] == mode)
        and (path is None or row["trial"]["path"] == path)
    ]


def _numbers(rows, getter):
    return [value for row in rows if (value := getter(row)) is not None]


def _timing(rows, key, scale=1):
    return [value * scale for value in _numbers(rows, lambda row: row["timings"].get(key))]


def _points(axis, position, samples, color, *, width=0.14, label=None):
    if not samples:
        return None
    if len(samples) == 1:
        positions = [position]
    else:
        positions = [position + width * (2 * i / (len(samples) - 1) - 1) for i in range(len(samples))]
    axis.scatter(positions, samples, color=color, s=17, alpha=0.56, linewidths=0, zorder=2)
    middle = median(samples)
    if len(samples) >= 2:
        q1, _, q3 = quantiles(samples, method="inclusive")
        axis.vlines(position, q1, q3, colors=color, linewidth=3, zorder=3)
    axis.scatter([position], [middle], color=color, marker="_", s=156, linewidths=2.2, label=label, zorder=4)
    return middle


def _axes(axis, x, labels, ylabel, *, bottom=0):
    axis.set_xticks(x, labels)
    axis.set_ylabel(ylabel)
    if bottom is not None:
        axis.set_ylim(bottom=bottom)
    axis.grid(axis="y", color="#d8e0e6", linewidth=0.75)
    axis.set_axisbelow(True)
    axis.spines[["right", "top"]].set_visible(False)


def _footnote(figure, text):
    figure.text(0.01, 0.008, text, fontsize=8, color="#475360", va="bottom")


def _save(figure, output, name, title, note):
    figure.suptitle(title, x=0.012, ha="left", fontsize=15, weight="bold")
    _footnote(figure, note)
    figure.tight_layout(rect=(0, 0.045, 1, 0.94))
    figure.savefig(output / f"{name}.png", dpi=175, facecolor="white")


def _latency_workers(plt, rows, output):
    fig, grid = plt.subplots(1, 3, figsize=(11, 3.9))
    for ax, profile, label in zip(grid, PROFILES, PROFILE_LABELS, strict=True):
        for i, workers in enumerate(WORKERS):
            subset = _observations(rows, "primary", profile=profile, workers=workers)
            _points(
                ax,
                i - 0.15,
                _timing(subset, "database_seconds"),
                COLORS[0],
                width=0.09,
                label="DB state writes" if i == 0 else None,
            )
            _points(
                ax,
                i + 0.15,
                _timing(subset, "driver_seconds"),
                COLORS[1],
                width=0.09,
                label="Driver terminal receipt" if i == 0 else None,
            )
        _axes(ax, range(3), WORKERS, "Elapsed time (s)")
        ax.set_title(label, loc="left")
        ax.set_xlabel("Worker processes")
    handles, labels = grid[0].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="upper right", bbox_to_anchor=(0.99, 0.99), ncol=2, frameon=False, fontsize=9)
    _save(
        fig,
        output,
        "01-latency-workers",
        "Workflow latency by worker count",
        "Each dot is a measured trial. Horizontal markers show medians and vertical bars span the middle 50%.",
    )
    plt.close(fig)


def _speedup(plt, rows, output):
    fig, ax = plt.subplots(figsize=(7.6, 4.4))
    for index, (profile, label, color) in enumerate(zip(PROFILES, PROFILE_LABELS, COLORS, strict=True)):
        serial = _timing(_observations(rows, "primary", profile=profile, workers=1), "database_seconds")
        if not serial:
            continue
        for i, workers in enumerate(WORKERS):
            sample = _timing(_observations(rows, "primary", profile=profile, workers=workers), "database_seconds")
            _points(
                ax,
                i + (index - 1) * 0.22,
                [median(serial) / seconds for seconds in sample if seconds > 0],
                color,
                label=label if i == 0 else None,
                width=0.075,
            )
    _axes(ax, range(3), WORKERS, "Speedup over one-worker median (×)")
    ax.axhline(1, color="#657480", linestyle="--", linewidth=1)
    ax.set_xlabel("Worker processes")
    if ax.get_legend_handles_labels()[0]:
        ax.legend()
    _save(
        fig,
        output,
        "02-speedup-workers",
        "Database-observed speedup",
        "Each dot divides the matching profile’s one-worker median makespan by an individual trial.",
    )
    plt.close(fig)


def _workload(plt, rows, output, manifest):
    fig, ax = plt.subplots(figsize=(8.6, 4.4))
    labels = []
    for i, (profile, name) in enumerate(zip(PROFILES, PROFILE_LABELS, strict=True)):
        descriptor = manifest["fixtures"].get(profile, {}).get("profile")
        labels.append(
            f"{name}\n{descriptor['width']}×{descriptor['height']} · {descriptor['seconds']} s" if descriptor else name
        )
        for index, (workers, color) in enumerate(zip(WORKERS, COLORS, strict=True)):
            sample = _timing(_observations(rows, "primary", profile=profile, workers=workers), "database_seconds")
            _points(
                ax, i + (index - 1) * 0.22, sample, color, width=0.08, label=f"{workers} worker(s)" if i == 0 else None
            )
    _axes(ax, range(3), labels, "Database makespan (s)")
    if ax.get_legend_handles_labels()[0]:
        ax.legend()
    _save(
        fig,
        output,
        "03-latency-workload",
        "Workflow latency by source profile",
        "Source resolution and duration vary together across these three profiles. Frame rate is fixed at 24 fps.",
    )
    plt.close(fig)


def _bounds(plt, rows, output):
    fig, grid = plt.subplots(1, 2, figsize=(10, 4.5))
    for ax, serial in zip(grid, (False, True), strict=True):
        upper = 0
        for workers, color in zip(WORKERS, COLORS, strict=True):
            points = []
            for row in _observations(rows, "primary", workers=workers):
                bound = (
                    row.get("serial_reference", {}).get("bound_seconds")
                    if serial
                    else row.get("lifecycle", {}).get("analysis", {}).get("ideal_fixed_weight_bound_seconds")
                )
                makespan = row["timings"].get("database_seconds")
                if bound is not None and makespan is not None:
                    points.append((bound, makespan))
            if points:
                x, y = zip(*points, strict=True)
                upper = max(upper, *x, *y)
                ax.scatter(x, y, color=color, alpha=0.57, s=21, label=f"{workers} worker(s)")
        ax.plot([0, upper], [0, upper], color="#657480", linestyle="--", linewidth=1)
        ax.set_title("Serial median weights" if serial else "Observed within-trial weights", loc="left")
        ax.set_xlabel("Fixed-weight bound (s)")
        ax.set_ylabel("Observed DB makespan (s)")
        ax.grid(alpha=0.24)
        if ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=8)
    _save(
        fig,
        output,
        "04-makespan-bound",
        "Observed makespan and DAG reference bounds",
        "Each dot is a clean trial. Serial reference weights can change when tasks compete for resources.",
    )
    plt.close(fig)


def _baselines(plt, rows, output):
    fig, ax = plt.subplots(figsize=(8.2, 4.1))
    full = _observations(rows, "primary", profile="moderate", workers=1)
    series = (
        _timing(_observations(rows, "references", path="direct"), "reference_seconds"),
        _timing(_observations(rows, "references", path="handler"), "reference_seconds"),
        _timing(full, "database_seconds"),
        _timing(full, "driver_seconds"),
    )
    for i, samples in enumerate(series):
        _points(ax, i, samples, COLORS[min(i, 2)])
    _axes(
        ax,
        range(4),
        ["Direct FFmpeg", "Standalone\nhandlers", "Full engine\nDB writes", "Full engine\ndriver"],
        "Elapsed time (s)",
    )
    _save(
        fig,
        output,
        "05-execution-baselines",
        "Moderate workload with one serial slot",
        "Direct timing covers transformations. Handler timing includes probes and validation. Driver timing includes submit and poll.",
    )
    plt.close(fig)


def _stage_values(rows, name, *, scale=1, ledger=False):
    result = []
    for row in rows:
        tasks = row.get("stage_tasks", [])
        if not ledger and row.get("telemetry", {}).get("status") != "sealed":
            continue
        values = [task["seconds"].get(name) for task in tasks]
        if values and all(value is not None for value in values):
            result.append(sum(values) * scale)
    return result


def _queue(plt, rows, output):
    fig, grid = plt.subplots(1, 2, figsize=(11.2, 4.3))
    groups = [(profile, workers) for profile in PROFILES for workers in WORKERS]
    for ax, metric, label in zip(
        grid, ("dependency_wait", "ready_queue_wait"), ("Dependency wait", "Ready-queue wait"), strict=True
    ):
        for i, (profile, workers) in enumerate(groups):
            series = _observations(rows, "primary", profile=profile, workers=workers)
            _points(ax, i, _stage_values(series, metric, ledger=True), COLORS[PROFILES.index(profile)])
        _axes(
            ax,
            range(len(groups)),
            [f"{profile[0].upper()}·{workers}" for profile, workers in groups],
            "Aggregate task wait (s)",
        )
        ax.set_title(label, loc="left")
    _save(
        fig,
        output,
        "06-queue-dependency",
        "Dependency and ready-queue waiting",
        "L/M/R denotes source profile. The number denotes workers. Task wait intervals can overlap in wall time.",
    )
    plt.close(fig)


def _media(plt, rows, output):
    fig, grid = plt.subplots(1, 3, figsize=(11.1, 4.4))
    for ax, stage, label, scale, unit in zip(
        grid,
        ("ffmpeg", "ffprobe", "publication_copy"),
        ("FFmpeg calls", "FFprobe calls", "Publication copies"),
        (1, 1000, 1000),
        ("s", "ms", "ms"),
        strict=True,
    ):
        for i, workers in enumerate(WORKERS):
            series = _observations(rows, "primary", profile="moderate", workers=workers)
            _points(ax, i, _stage_values(series, stage, scale=scale), COLORS[0])
            if stage == "publication_copy":
                _points(
                    ax,
                    i + 0.28,
                    _stage_values(series, "publication_preparation", scale=scale),
                    COLORS[1],
                    label="Full preparation" if i == 0 else None,
                    width=0.08,
                )
        _axes(ax, range(3), WORKERS, f"Aggregate task time ({unit})")
        ax.set_title(label, loc="left")
        ax.set_xlabel("Workers")
        if ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=8)
    _save(
        fig,
        output,
        "07-media-publication",
        "Media inspection, encoding, and publication",
        "Moderate workload. Preparation includes independent copies. The plotted task times may overlap.",
    )
    plt.close(fig)


def _http(plt, rows, output):
    fig, grid = plt.subplots(1, 2, figsize=(11.3, 4.6))
    for ax, stages, scale, unit in (
        (
            grid[0],
            (
                ("Upload", "http_upload_seconds"),
                ("Submission", "submission_ack_seconds"),
                ("Poll bound", "terminal_observation_window_seconds"),
                ("Metadata", "http_metadata_seconds"),
                ("Downloads", "http_download_seconds"),
            ),
            1000,
            "ms",
        ),
        (
            grid[1],
            (
                ("DB engine", "database_seconds"),
                ("Submit to\nterminal", "driver_seconds"),
                ("Upload to\nlast download", "http_upload_to_download_seconds"),
            ),
            1,
            "s",
        ),
    ):
        for i, (_, metric) in enumerate(stages):
            for j, workers in enumerate((1, 2)):
                subset = _observations(rows, "http", workers=workers)
                _points(
                    ax,
                    i + (j - 0.5) * 0.29,
                    _timing(subset, metric, scale),
                    COLORS[j],
                    width=0.095,
                    label=f"{workers} worker(s)" if i == 0 else None,
                )
        _axes(ax, range(len(stages)), [label for label, _ in stages], f"Elapsed time ({unit})")
        if ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=8)
    _save(
        fig,
        output,
        "08-http",
        "Moderate workflow over loopback HTTP",
        "Each trial uploaded the source and downloaded all seven official artifacts. Poll bound is a client observation window.",
    )
    plt.close(fig)


def _overhead(plt, rows, output):
    fig, grid = plt.subplots(1, 3, figsize=(11.2, 4.2))
    modes = ("off", "basic", "detail")
    for ax, metric, label in zip(
        grid,
        ("database_seconds", "driver_seconds", None),
        ("DB makespan (s)", "Driver latency (s)", "Trace volume (KiB)"),
        strict=True,
    ):
        for i, mode in enumerate(modes):
            subset = _observations(rows, "overhead", mode=mode)
            samples = _timing(subset, metric) if metric else [row["telemetry"]["trace_bytes"] / 1024 for row in subset]
            _points(ax, i, samples, COLORS[i])
        _axes(ax, range(3), [mode.title() for mode in modes], label)
    _save(
        fig,
        output,
        "09-telemetry-overhead",
        "Local telemetry overhead experiment",
        "Lightweight workflow, one worker, and migration 008 active throughout. Volume includes process seals.",
    )
    plt.close(fig)


def _resources(plt, rows, output, root):
    fig, grid = plt.subplots(2, 2, figsize=(10.1, 6.5))
    groups = (("moderate", 1), ("moderate", 2), ("moderate", 4), ("representative", 2))
    for i, (profile, workers) in enumerate(groups):
        points = [[], [], [], []]
        for row in _observations(rows, "resources", profile=profile, workers=workers):
            path = root / row["run_path"] / "resources.jsonl"
            if not path.is_file():
                continue
            snapshots = [json.loads(line) for line in path.read_text().splitlines()]
            children = [proc for shot in snapshots for proc in shot["processes"] if proc["role"] == "ffmpeg"]
            cpus = [child["cpu_percent_one_core"] for child in children if child["cpu_percent_one_core"] is not None]
            rss = [child["rss_bytes"] for child in children if child["rss_bytes"] is not None]
            available = [
                shot["system_available_bytes"] for shot in snapshots if shot["system_available_bytes"] is not None
            ]
            observer = row.get("resources", {}).get("max_sampler_iteration_ns")
            for series, value in zip(
                points,
                (
                    max(cpus) if cpus else None,
                    max(rss) / 2**20 if rss else None,
                    min(available) / 2**30 if available else None,
                    observer / 1e6 if observer is not None else None,
                ),
                strict=True,
            ):
                if value is not None:
                    series.append(value)
        for ax, samples in zip(grid.flat, points, strict=True):
            _points(ax, i, samples, COLORS[0])
    labels = ["Mod·1", "Mod·2", "Mod·4", "Rep·2"]
    panels = (
        ("Peak sampled FFmpeg CPU", "% of one core"),
        ("Peak sampled FFmpeg RSS", "MiB"),
        ("Minimum available host memory", "GiB"),
        ("Longest sampler pass", "Milliseconds"),
    )
    for ax, (title, unit) in zip(grid.flat, panels, strict=True):
        _axes(ax, range(4), labels, unit)
        ax.set_title(title, loc="left")
    _save(
        fig,
        output,
        "10-resource-profiles",
        "Separate resource-profiling trials",
        "Each dot is a trial-level sampled observation. CPU and RSS peaks are from a single FFmpeg process.",
    )
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("benchmark_directory", type=Path)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    root = args.benchmark_directory.resolve()
    output = (args.output_dir or root / "figures").resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.environ.setdefault("MPLCONFIGDIR", str(output / ".matplotlib"))
    cache = output / ".cache"
    cache.mkdir(exist_ok=True)
    os.environ.setdefault("XDG_CACHE_HOME", str(cache))
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.labelcolor": "#28333b"})
    with (root / "manifest.json").open() as file:
        manifest = json.load(file)
    with (root / "trials.jsonl").open() as file:
        rows = [json.loads(line) for line in file if line.strip()]
    for figure in (_latency_workers, _speedup, _bounds, _baselines, _queue, _media, _http, _overhead):
        figure(plt, rows, output)
    _workload(plt, rows, output, manifest)
    _resources(plt, rows, output, root)
    (output / "manifest.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "suite_id": manifest["suite_id"],
                "matplotlib": matplotlib.__version__,
                "source": "trials.jsonl and per-trial resources.jsonl",
                "figure_files": [path.name for path in sorted(output.glob("??-*.png"))],
            },
            indent=2,
        )
        + "\n"
    )
    print(f"Wrote ten figures to {output}")


if __name__ == "__main__":
    main()
