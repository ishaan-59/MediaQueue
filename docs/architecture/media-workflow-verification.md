# Concurrent Media Workflow Verification

Milestone 6B exercises the revision 1 production media handlers through the
existing artifact worker and independent recovery CLI. The experiment owns its
catalog, managed storage, processes, and fault checkpoints. Worker admission,
heartbeats, completion, and reconciliation still use the ordinary engine paths.

## Workloads and bindings

| Workload | Frame size | Duration | Rate | Purpose |
|---|---|---|---|---|
| `light` | 320×180 | 5 s | 24 fps | Routine PostgreSQL tests and publication fault experiments |
| `moderate` | 1280×720 | 20 s | 24 fps | Concurrent encoding and graceful shutdown |
| `representative` | 1920×1080 | 60 s, optionally 90 or 120 s | 24 fps | Sustained encoding and abrupt worker loss |

The generator encodes a moving FFmpeg test pattern with seeded noise, a
440 Hz mono test tone at 48 kHz, and red, green, blue, and yellow markers
covering successive quarters. The source uses H.264 and AAC in MP4. FFmpeg's
`lavfi`, test-pattern, noise, and drawing filters are needed to generate the
fixture. An operator can supply a supported local `--source` matching the
profile size, duration, and frame rate. Known-color assertions apply to
generated fixtures. Both paths register a managed source copy.

```mermaid
flowchart LR
    S["Registered source"] --> A["A · Compress to 720p"]
    S --> B["B · Compress to 480p"]
    S --> C["C · Source thumbnail"]
    A --> D["D · Trim 10–25 s"]
    B --> E["E · Trim 30–45 s"]
    D --> F["F · Thumbnail from D"]
    E --> G["G · Thumbnail from E"]
    D -. "Control only" .-> G
```

A, B, and C start queued and bind `SourceRef(source_id)`. D, E, F, and G
start blocked. Their named `video` inputs bind to upstream official outputs
with `TaskOutputRef`. G binds `TaskOutputRef("E", "video")` and declares
`control_dependencies=("D",)`. The control experiment holds D until E
succeeds and queries PostgreSQL to verify G stays blocked. Trim and thumbnail
timestamps scale with source duration. The height caps preserve smaller
sources at their existing resolution.

The report compares each successful task's input artifact ID, key, and path
with the official ledger. It checks each output's producing attempt, size,
read-only mode, SHA-256 digest, and media properties. It also decodes small
samples. D must show red then green, E must show blue, and the three thumbnails
must show yellow, green, and blue respectively. The representative run
produced 1280×720 and 854×480 MP4s with their source duration and two 15-second
clips, all with mono AAC. Production media validity and publication use the
[standard artifact path](workflow-artifacts.md#authorized-publication).

## Run the experiments

Use a local PostgreSQL database dedicated to experiments. The harness accepts
`mediaqueue_experiments` or `mediaqueue_test` over a local socket or loopback
and reads the URL from `MEDIAQUEUE_EXPERIMENT_DATABASE_URL`. It creates a fresh
schema, applies migrations `003` through `006` and `008` there, and binds a new managed
root in a private temporary directory. The worker factory verifies the
expected database, schema, root, and namespace before enabling instrumentation.

```bash
createdb mediaqueue_experiments
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'

python -m examples.parallel_media_workflow --workload moderate --workers 1 --report /tmp/media-single.json
python -m examples.parallel_media_workflow --workload moderate --workers 2 --report /tmp/media-two.json
python -m examples.parallel_media_workflow --workload moderate --workers 4 --report /tmp/media-four.json
python -m examples.parallel_media_workflow --workload moderate --workers 4 --capabilities --report /tmp/media-split.json
python -m examples.parallel_media_workflow --workload light --workers 2 --scenario control --report /tmp/media-control.json
```

Each execution worker is an independent `workflow_cli worker` process with a
distinct worker ID. The harness starts `workflow_cli recover` separately. It
uses a contract-identical registry that wraps production handlers to record
their inputs and elapsed times. With `--capabilities`, the CLI reports A and B
as unavailable to a thumbnail-only registry, including each pinned revision
and fingerprint. A worker with a changed compression revision spends zero
attempts. The four-worker variant then gives worker 4 the thumbnail registry
and workers 1–3 the compression and trim registry.

Use new paths for reports. Without `--report`, the harness prints JSON.
The schema and temporary files are discarded after each experiment, including
its offline quarantine. Reported paths and IDs describe that completed run.
Reports also record worker and FFmpeg process IDs, tool versions, host
configuration, parameters, claim and completion timestamps, per-attempt,
handler, and preparation times, digests, observed encoding overlap, and where
applicable lease detection and replacement timing.

## Fault and shutdown checkpoints

```bash
python -m examples.parallel_media_workflow --workload representative --workers 2 --scenario encoding --report /tmp/media-encoding.json
python -m examples.parallel_media_workflow --workload light --workers 2 --scenario prepared --report /tmp/media-prepared.json
python -m examples.parallel_media_workflow --workload light --workers 2 --scenario uncommitted --report /tmp/media-rollback.json
python -m examples.parallel_media_workflow --workload moderate --workers 2 --scenario graceful --report /tmp/media-graceful.json
python -m examples.parallel_media_workflow --workload light --workers 2 --scenario permanent --report /tmp/media-permanent.json
```

| Scenario | Checkpoint and observed result |
|---|---|
| Encoding | The harness sends SIGKILL after observing real FFmpeg frame progress for A. FFmpeg advances again after the worker has exited. The experiment supervisor then stops and reaps its own child. The partially written staging file remains unpublished. |
| Prepared | A checkpoint holds the task after the verified output has been copied into the publication area. SIGKILL leaves the read-only copy unregistered and D blocked. Recovery identifies the old staging and preparation directories. |
| Uncommitted | The existing insertion function inserts publication metadata inside its transaction. The checkpoint records the row from that connection. Other sessions see no publication. SIGKILL closes the connection and PostgreSQL rolls the row back. |
| Graceful | SIGTERM is sent during A's real encode. The CLI completes and publishes A, continues renewing its heartbeat through the held pre-publication checkpoint, exits cleanly, and leaves B and C queued. Other workers finish the graph. |
| Permanent | D submits with a valid parameter shape and encounters an out-of-range end at runtime. F is skipped through its data dependency and G through its control dependency. Neither spends an attempt. E is held while D fails, so the aggregate status stays running until independent work completes. |

The three abrupt-loss experiments use a three-second lease and database
timestamps from normal heartbeat and recovery activity. A's first attempt
expires, independent C succeeds, and A is observed queued before a compatible
replacement claims attempt 2. D consumes the replacement's published output.
The experiments verify new attempt and staging IDs, one official result per
successful task, and the unchanged official digest after editing old staging.
The two publication variants also replay completion with the abandoned token
and verify rejection. A lost acknowledgment following a **successful commit**
is covered by the existing ambiguous-commit regression tests.

## Subprocess supervision and reconciliation

Production `run_tool()` uses an argument vector, closed stdin, a new process
session, bounded stdout and stderr capture, and a monotonic deadline. On a
normal timeout the worker terminates its group and reaps its direct child.
SIGTERM lets the CLI finish its active claim. SIGKILL prevents the worker from
performing that cleanup, and a lease can only revoke database publication
authority. On the tested arm64 Mac, an actual FFmpeg encode continued after
SIGKILL of its worker. The experiment-only intermediate supervisor was
reparented to PID 1 and reported continued frame progress from the same
FFmpeg child. Automatic cleanup after a production worker dies remains an
operational limitation. [Python subprocess documentation](https://docs.python.org/3.12/library/subprocess.html)

The harness adds the intermediate supervisor in the worker's media-tool
group. It retains a `Popen` handle for its own FFmpeg or FFprobe child.
The experiment controls the supervisor through files in its private
directory. The supervisor signals and reaps its child on cancellation or its
deadline. The parent controls only worker and recovery processes it launched.
It requests cleanup in exception handling and waits for
completion records from started supervisors. Reported PIDs are evidence for
operators. Cleanup uses owned process handles.

Reconciliation first verifies that the active attempt is excluded from the
orphan list. After recovery and after all workers and supervised tools have
exited, the harness moves only the expired attempt directories reported by
the ledger into an offline quarantine in its temporary directory. It leaves
the official files in place, temporarily moves the fixture source to
exercise missing-file detection, and restores it. Normal production
reconciliation remains read-only. Follow the
[offline cleanup procedure](workflow-artifacts.md#offline-orphan-cleanup).

## Diagnostic observations

The runs used Python 3.12.4, PostgreSQL 17.12, FFmpeg and FFprobe 8.1.2, and
an arm64 Mac with eight logical CPUs. The moderate source was 6,528,812 bytes
and the representative source 40,286,196 bytes.

| Workload | Workers | Elapsed from worker/recovery startup to terminal status | Overlap in A/B advancing frame intervals |
|---|---:|---:|---:|
| Moderate | 1 | 16.09 s | — |
| Moderate | 2 | 19.44 s | 5.56 s |
| Moderate | 4 | 16.61 s | 5.85 s |
| Moderate, split registry | 4 | 14.03 s | 4.72 s |
| Representative | 2 | 31.99 s | 17.28 s |

The overlap uses monotonic timestamps from FFmpeg `-progress` frame
reports for two distinct process IDs. A reported interval starts at the
first positive frame count and ends at the last advancing frame sample while
the encoder is active. The lightweight concurrency test synchronizes the
two branches before launch to make this observable on short clips. Larger
runs use their ordinary claim order. The diagnostic elapsed time includes
worker startup, probes, handlers, and publication. Per-attempt time includes
more than encoding. These are instrumented observations from single runs.
Controlled repeated trials are needed to attribute the observed differences
to CPU contention, scheduler behavior, or publication overhead.
[FFmpeg progress reporting](https://ffmpeg.org/ffmpeg.html#Main-options)

In the representative crash run, FFmpeg advanced from frame 6 to frame 12
after the worker was killed and before the supervisor stopped it. Recovery
recorded expiration 87 ms after the last lease deadline, and the compatible
replacement claimed task A about 3.09 s after requeue, including worker
startup. Detection took 106 ms after the deadline at the prepared-file
checkpoint and 23 ms after the deadline at the uncommitted-insert checkpoint.

## Regression tests

The default suite includes the lightweight concurrent graph, catalog
isolation, permanent branch failure, and supervisor cleanup. Run the
four-worker, elapsed-lease, publication rollback, and graceful-drain tests
against the dedicated test database using the opt-in flag.

```bash
MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS=1 python -m pytest -q -rs \
  tests/test_parallel_media_workflow_postgres.py tests/test_media_recovery_postgres.py \
  -k 'four_specialized or abrupt_media or cli_sigterm'
```
