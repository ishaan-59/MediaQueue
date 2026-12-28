# Reproducible software-only benchmarking

Milestone 7B measures how source size and worker count affect single-workflow
latency, where the execution time is observed, and how much work can overlap.
The comparison includes direct FFmpeg, standalone production handlers, the
database-backed engine, and the local HTTP interface. The four research
configurations remain software-only, model-only, simulated inference, and
integrated execution. The manifest identifies the software-only configuration.

## Repository and measurement audit

The pre-change suite passed 282 tests with PostgreSQL 17.12 and FFmpeg/FFprobe
8.1.2, including all five opt-in media cases. The audit reviewed migrations
through `008`, the DAG, claim and completion transactions, the software media
contracts, and the concurrent, recovery, HTTP, and timing demos. The worker and
recovery CLI default to a two-second poll. The earlier demonstrations used
100 ms. The benchmark obtains the effective production defaults from the CLI
and passes them explicitly to each independently supervised process.

The benchmark validator checks schema, experiment and process identity,
versioned span names, unique IDs, parent links where available, durations,
applicable phases, and required request or attempt context. It compares
attempt identities, contract revision, and fingerprint against the ledger.
Artifact lookup can be by workflow or artifact ID. The other identifier can
be absent on those observations. Parent spans let validation children inherit
the workflow submitted by a parent that received its ID later. Request ID joins
ASGI and client observations without subtracting their clocks. CLI preflight,
other workflows, idle polls and compatibility routes stay out of task-stage
aggregates. The original trace inventory remains useful for general runs.
[Milestone 7A metric dictionary](performance-instrumentation.md#metric-dictionary)

## Workloads and plan

Each source is moving test content with seeded noise, a red → green → blue →
yellow marker, and a synthetic 440 Hz mono tone. The source generator emits
8-bit H.264 with the veryfast preset and CRF 23, plus AAC in MP4. The actual
generation arguments and inspected stream properties are recorded with the
source digest and byte size. Production transformations use libx264 medium,
automatic encoder threads, and 128 kbps AAC at 48 kHz where audio is retained.

| Profile | Geometry | Duration | Rate |
|---|---:|---:|---:|
| Lightweight | 320 × 180 | 5 s | 24 fps |
| Moderate | 1280 × 720 | 20 s | 24 fps |
| Representative | 1920 × 1080 | 60 s | 24 fps |

The seven-task graph is `source → A → D → F`, `source → B → E → G`, and
`source → C`, with a control-only edge `D → G`. A and B cap the source height
at 720 and 480 respectively, with no change in lightweight geometry. C takes
a source thumbnail, D and E re-encode trimmed intervals, and F and G take
thumbnails from their respective official clips. The trim and thumbnail
positions scale against the 60-second profile. The manifest records the
exact task specifications and pinned production contract fingerprints.

| Experiment | Configurations | Warm-ups | Measured |
|---|---|---:|---:|
| Primary engine | Three source profiles × 1, 2 and 4 worker processes | 18 | 90 |
| Serial references | Moderate × direct FFmpeg and standalone production handlers | 4 | 20 |
| Loopback HTTP | Moderate × 1 and 2 workers | 4 | 20 |
| Telemetry overhead | Lightweight × 1 worker × off, basic and detail | 6 | 30 |
| Resource profiling | Moderate × 1, 2 and 4 workers, plus representative × 2 | 0 | 12 |
| **Total** | | **32** | **172** |

Every warm-up block and every measured block visits its configurations in
seeded shuffled order. The default seed is 703. Warm-ups come before measured
trials within a group and remain visible in the raw data. The resource set runs
after the latency and overhead experiments on the already warmed server. The
serial full-engine baseline reuses the primary moderate one-worker trials.
`--smoke` checks every path with one measured trial per selected cell of its
smaller matrix. It is separate from the full repetitions.

## Controls and catalog

Generate fixtures once before timed work and reuse identical source bytes
and the same graph within each profile. A per-trial managed copy or HTTP upload
uses a fresh storage root. Each trial has a fresh experiment ID, workflow,
attempts, telemetry directory, and PostgreSQL schema. The engine schema uses
migrations `003` through `006` and `008`. The HTTP schema also includes
`001`, `002`, and `007`, while the measured requests use structured routes.
The dedicated local catalog can contain multiple experiments isolated by
search path. The runner drops only its own schema.

The PostgreSQL and operating-system caches are allowed to warm throughout the
session. Fixture generation, two repetition blocks of warm-up per latency
configuration, and the untimed moderate reference plan prime the environment.
Workers, recovery, and the API are recreated per trial. They report ready
before submission. The phase between readiness, the first empty poll, and
submission can affect waiting under the two-second CLI polling interval.
Fresh managed copies have variable page-cache residency. The harness avoids a
cache purge and uses the same polling policy across the comparisons.

The primary driver and HTTP client sleep 200 ms between nonterminal polls.
The lease is 30 s, heartbeats are every 5 s, and recovery reads up to 100
candidates per pass. Each main engine and HTTP run uses basic telemetry and
leaves the resource sampler disabled. Ambient load, power source, available
memory, and available thermal limits are recorded around each trial. The
environment record captures machine, Python, dependencies, tool versions,
filtered PostgreSQL settings and a runtime source digest. PostgreSQL
credentials and unrelated environment variables stay outside the manifest.

## Timed windows

| Path | Start | End and exclusions |
|---|---|---|
| Database-observed engine | Earliest root write of `queued` | Last terminal task write. Both observations precede commit. Worker startup, source registration, and pre-submission work have their own boundaries. |
| Engine driver | Call to persist the prepared workflow spec | Receipt of a terminal database poll. Includes validation, persistence and polling. |
| Direct FFmpeg | Enter serial transformation loop with commands prepared | Last transformation returned and output receipt recorded. Equivalent commands are captured from successful production handlers in an untimed reference run. Path operands are mapped to benchmark-owned files. Input properties for command construction and final verification are prepared outside measurement. |
| Standalone handlers | Enter serial graph loop with registry and graph prepared | Last handler returned and output receipt recorded. Includes input inspection, parameter checks, transformations, output inspection and verification, and benchmark context assembly. Intermediate inputs are the preceding handler's local output. |
| API-driven | Send structured submission for the registered upload | Fully receive the first terminal response body. Submission acknowledgment and API polling remain separate observations. |
| Upload to download | Begin the streamed multipart upload | Receive the final byte of the seventh output into a local file. Includes submission, terminal polling and artifact listing. All outputs, including intermediates, are fetched. |

The direct path uses the production FFmpeg invocations, including re-encoded
trims, filters, dimensions, audio settings and thumbnail seek behavior. The
standalone path has no scheduling, database leases, publication copies, or
official metadata transaction. It uses the same handler, media tool deadlines
and serial graph order. All reference results are checked after timing against
stream properties and decoded marker colors. The first measured comparable
engine and one-worker HTTP trial are checked against the same reference. SHA-256
equality is recorded as additional evidence. Differences between paths include
several distinct boundaries and are whole-path comparisons.

The HTTP result keeps upload source bytes and downloaded bytes. ASGI spans
record received body bytes, multipart time, managed copy and registration,
response send acknowledgment, and artifact lookup. HTTP client receipt uses
its own monotonic clock. The window from the start of the last nonterminal
poll to receipt of the first terminal response is an upper bound on terminal
observation delay. The poll round-trip sum omits sleeps, and its request work
can overlap engine work.

## Analysis and validity

Each planned trial has a stable key. A new execution attempt for a trial gets
a fresh trace and scratch directory. A per-trial result is published
atomically after execution, including a failed outcome. Resume reads the saved
manifest, checks effective controls, execution sources, dependency and tool
versions, database settings, and fixture digests, then skips completed trial
keys. It records the resume environment separately. Interruptions preserve
their execution evidence. The driver holds a single-writer output lock and
stops only owned service processes before cleaning successful scratch storage.
It retains scratch for failed or interrupted trials. A forced external
termination can leave resources for inspection.

A successful workflow with missing spans retains its authoritative outcome,
database timings and client timings. The report flags trace loss or invalidity,
and excludes that trial from span-derived stage summaries. An incomplete or
unavailable measurement carries a missing value. Sampling and dropping have
separate counts, and a missing seal can leave those totals incomplete. A
failed or retried workflow has no conventional clean-success DAG result.
All raw trial observations remain in the dataset regardless of runtime.

Database task occupancy is the union of per-worker claim-to-finish ledger
intervals divided by observed makespan. Aggregate occupancy is the sum of
those busy unions divided by all configured worker slots times makespan.
Workers without claims contribute zero busy time and still count in capacity.
The weighted longest path includes the control dependency. The fixed-weight
reference bound is the larger of path length and total work divided by worker
count, given comparable workers, fixed weights and no additional overhead.
A separate estimate uses one-worker median task weights for the same profile.
Observed concurrent durations can change with resource contention. The
reference is diagnostic and ledger occupancy is distinct from CPU activity.

Stage summaries show individual tasks and across-task sums for a named stage.
Overlapping task intervals and nested phases such as file copy and artifact
preparation remain separately labeled. Parent-lock SQL includes execution
and round trip. Usage rates report tasks completed per observed engine second
within one workflow. Sustained multi-workflow throughput requires a different
experiment.

Each configuration includes planned and completed counts, successes, failures,
incomplete traces, and mean, median, sample standard deviation, minimum,
maximum and inclusive quartiles. Warm-up observations are retained outside
these summaries. Speedup divides the one-worker median by the matching
configuration median. Latency and telemetry volume are separately reported.
The overhead experiment keeps migration `008` active for off, basic, and
detail. It measures local telemetry collection and export with that migration
installed. Ten observations per cell give an initial estimate with limited
tail resolution. The analysis keeps slow observations and records
environment conditions rather than applying an outlier filter.

The resource trials use a one-second sleep after each sample. Actual spacing,
longest pass wall time, and observer thread CPU time appear separately.
Measurements include per-process CPU, sampled utilization in one-core units,
RSS, threads, observed subprocesses, host available memory, swap, disk
counters, and managed logical bytes. Process CPU and disk deltas cover
intervals bracketed by samples of the same PID and creation time. Short-lived
processes and peaks between samples can be missed. A role's peak RSS is the
maximum observed single-process RSS. Shared memory and host counters limit
attribution. Process disk counters unavailable on macOS remain unknown.

## Reproduce and inspect the results

Use the development requirements, a supported FFmpeg and FFprobe installation,
and a dedicated local database that permits creating schemas.

```bash
createdb mediaqueue_experiments
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'
python -m examples.benchmark --smoke --output-dir data/benchmarks/smoke-7b
python -m examples.benchmark --output-dir data/benchmarks/7b-repeat --seed 703
```

Use a fresh output directory. Select groups with `--experiments`; use
`--profiles` and `--workers` for the primary engine grid. The other experiments
keep their fixed profiles and worker counts. Override repetition counts with
`--warmups`, `--repetitions`, and `--resource-repetitions`. To sample the
dedicated PostgreSQL tree, pass the verified postmaster PID as `--postgres-pid`.

```bash
python -m examples.benchmark --resume --output-dir data/benchmarks/7b-repeat
python -m examples.benchmark.report data/benchmarks/7b-repeat
python -m examples.benchmark.figures data/benchmarks/7b-repeat
```

Figures use Matplotlib 3.9 or newer, available as a development plotting
dependency. The report can also be rebuilt from a stopped partial run. The
runner writes `manifest.json`, `environment.json`, each trial's `result.json`
and service logs, plus optional traces and resource samples. The consolidated
`trials.jsonl`, `summary.json`, `summary.csv`, `stage_summary.csv`,
`resource_summary.csv`, and `figures/` are reproducible from those raw
records. Generated fixtures and raw traces are local artifacts under ignored
`data/benchmarks/`. Run the normal suite with `MEDIAQUEUE_TEST_DATABASE_URL`
and `MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS=1` to include the five media experiments.

## Implementation files

The entry point and experiment controls live in `examples/benchmark/__main__.py`,
`plan.py`, `environment.py`, and `services.py`. `references.py` captures and
checks production command equivalence. `measurements.py` validates traces
and correlates attempt and HTTP timing. `report.py` and `figures.py` rebuild
the analysis independently of execution.

The benchmark reuses and extends `examples/media_workload.py` and
`examples/resource_observer.py`. Tests are in `tests/test_benchmark.py`.
Matplotlib is a development dependency in `requirements-dev.txt`. Operator
documentation is in this guide, the README, and the technical debt register.

The expanded regression suite passed 296 tests with zero skips, including
all five opt-in media cases. It covers configuration and ordering, warm-up
exclusion, result and trace identity, failed or incomplete observations,
statistics and occupancy, media equivalence, owned cleanup, and resume.

## Initial results

The full run used macOS 27.3.1 on an arm64 machine with eight logical CPUs
and 16 GiB of memory. Python was 3.12.4, PostgreSQL was 17.12, and FFmpeg and
FFprobe were 8.1.2. The Git revision was `874939ef9d9f85d91c3e36c81bfc3fb3c07dd473`
with a dirty worktree and separately recorded runtime source hashes. The
fixture files were 199,350, 6,528,812, and 40,286,196 bytes in increasing
profile order. Each was 24 fps H.264 with mono AAC at 48 kHz.

The complete dataset is in `data/benchmarks/milestone-7b/`. All 204 planned
trials succeeded, including 32 warm-ups and 172 measured trials. All 168
traced trials had complete exports with zero dropped or invalid records.
The 24 serial references and 12 off-mode overhead trials intentionally ran
with export disabled. The private PostgreSQL cluster had zero experiment
schemas after cleanup. A separate test interrupted a run during its second
trial and resumed it with a fresh experiment ID. The first result was
byte-for-byte identical after resume.

The database used a Unix-domain socket, 128 MiB of shared buffers, 4 GiB
effective cache size, 4 MiB of work memory, and synchronous commits, with
`fsync` and `full_page_writes` enabled. The original environment record
encoded parameter values and units in a single string. The same private
cluster was rechecked after the run and matched all original strings.
`postgres_settings.json` records each verified setting and its unit
separately, as future environment captures do. The original environment
file and its hash are retained.

### Primary engine

All 18 warm-ups and 90 measured workflows succeeded with sealed trace exports.
Times are seconds. Q1 and Q3 describe the middle 50% of observed DB makespans.
The speedup column compares the database median with the one-worker median for
the same fixture.

| Profile | Workers | DB median | DB Q1–Q3 | Driver median | DB speedup | Aggregate ledger occupancy |
|---|---:|---:|---:|---:|---:|---:|
| Lightweight | 1 | 3.443 | 3.412–3.489 | 3.616 | 1.000× | 40.7% |
| Lightweight | 2 | 2.891 | 2.861–3.041 | 3.013 | 1.191× | 27.4% |
| Lightweight | 4 | 2.836 | 2.778–2.914 | 2.999 | 1.214× | 14.7% |
| Moderate | 1 | 10.148 | 10.024–12.084 | 10.238 | 1.000× | 79.9% |
| Moderate | 2 | 9.928 | 9.656–11.590 | 9.988 | 1.022× | 71.1% |
| Moderate | 4 | 9.894 | 9.639–11.976 | 10.007 | 1.026× | 35.6% |
| Representative | 1 | 28.922 | 28.637–31.089 | 29.033 | 1.000× | 92.9% |
| Representative | 2 | 28.749 | 28.301–32.659 | 28.794 | 1.006× | 82.1% |
| Representative | 4 | 28.771 | 27.476–35.647 | 28.864 | 1.005× | 41.3% |

Peak active attempts were one, two, and three at one, two, and four workers,
respectively. The moderate and representative weighted critical path was
`A → D → F` in each measured run. With two representative workers, the
within-trial bound had a median of 26.540 s and the bound using one-worker
median task weights was 17.034 s. Observed median makespan was 28.749 s.
Aggregate task work rose from 26.865 s with one worker to 47.202 s with two,
while median overlap reached 20.494 s. The one-worker weights understate the
durations on the measured concurrent path. Representative output-task rates
were about 0.24 tasks per engine second at all three worker counts, measured
within single workflows.

The median first-root wait was close to two seconds in every configuration.
That coincides with the default idle polling interval and the submit-after-ready
startup policy. This is a reason to measure different polling intervals under
controlled arrival phase. In the lightweight serial run, the medians of the
aggregate FFmpeg and FFprobe intervals were 0.688 s and 0.608 s. In the
representative serial run they were 25.988 s and 0.726 s. FFmpeg's median
share of aggregate handler time ranged from roughly 53–57% for lightweight
to 97–98% for representative. In the representative two-worker cell, median
aggregate input resolution was 2.0 ms, publication copying was 27.8 ms,
completion transactions took 83.8 ms, and their driver exits took 2.9 ms.
Those are separately measured work intervals, with driver exit included in
the transaction. Queue and dependency wait distributions account for all
logical tasks and can overlap substantially.

### Serial path comparison

The direct and standalone references each completed two warm-ups and ten
measured runs with telemetry export off. All 24 runs matched the expected
stream properties, decoded markers and artifact SHA-256 digests. The comparable
full-engine verification also matched all seven outputs.

| Moderate, one worker or serial slot | Median (s) | Q1–Q3 (s) |
|---|---:|---:|
| Direct FFmpeg transformation loop | 7.174 | 7.142–7.213 |
| Standalone production handlers | 7.530 | 7.514–7.582 |
| Full engine, DB state-write window | 10.148 | 10.024–12.084 |
| Full engine, submission to driver terminal observation | 10.238 | 10.060–12.189 |

The full path includes the first queue wait and runs with basic telemetry.
The direct path has precomputed inputs for command construction. The
standalone path includes both probes and checks. The cells were collected in
separately interleaved groups on the same host. Comparing their medians
describes the complete execution paths. The stage measurements are the direct
evidence for inspection time, preparation, SQL and driver acknowledgment.

### HTTP and end-to-end

The four warm-ups and twenty measured HTTP workflows succeeded with complete
traces. Each request set uploaded 6,528,812 bytes of source media and received
11,391,373 bytes across the seven official outputs. The ranges below are Q1–Q3.

| Moderate HTTP window | One worker | Two workers |
|---|---:|---:|
| Upload response (ms) | 46.82 | 41.49 |
| Submission response (ms) | 15.42 | 14.26 |
| Database engine makespan (s) | 9.961 | 9.782 |
| Submission to client terminal observation (s) | 10.133 | 9.895 |
| Terminal observation window, upper bound (ms) | 224.08 | 226.49 |
| Artifact list response (ms) | 9.67 | 9.24 |
| Seven-output download window (ms) | 80.21 | 79.38 |
| Upload to final download, median (s) | 10.270 | 10.026 |
| Upload to final download, Q1–Q3 (s) | 10.129–10.361 | 10.011–10.054 |

The one-worker server medians were 3.60 ms in body receive awaits, 18.43 ms
in multipart parsing and spooling, and 8.86 ms inside the registration
transaction, including 6.08 ms for the managed copy. The artifact downloads
took 26.03 ms of summed ASGI send intervals and 80.21 ms in the client's
download window. Status reads can overlap active workflow execution. The
terminal observation window bounds the unknown poll lag from the client's clock.

### Telemetry overhead

Each mode used the same lightweight fixture, seven-task DAG, one worker,
and two warm-ups before ten measured trials. Database and driver metrics
measure different endpoints. The driver poll interval was 200 ms.

| Mode | DB median (s) | DB SD (ms) | DB mean / median change vs off (ms) | Driver median (s) | Driver mean / median change vs off (ms) | Median trace bytes |
|---|---:|---:|---:|---:|---:|---:|
| Off | 3.443 | 16.0 | 0 / 0 | 3.476 | 0 / 0 | 0 |
| Basic | 3.456 | 20.9 | +17.8 / +13.3 | 3.649 | +39.5 / +173.5 | 160,703 |
| Detail | 3.473 | 19.7 | +32.7 / +30.0 | 3.667 | +101.1 / +191.4 | 256,227 |

The driver distributions overlap and show variation on the scale of one
poll interval. The database differences are the observed shifts in this
local setup. Migration `008` was enabled in all three cells. The experiment
isolates changes of local telemetry mode, with infrastructure and clock
effects that are common to all cells.

### Separate resource trials

The sampler observed three runs for each cell. Spacing and observer CPU
columns are medians. The pass and process-peak columns are maxima across
the three runs. CPU percent describes one process relative to one logical
core. RSS is the largest single-process sample.

| Cell | Sample spacing (s) | Slowest pass (ms wall) | Observer CPU per trial (s) | Peak FFmpeg CPU | Peak FFmpeg RSS (MiB) | Max FFmpeg processes observed | Managed size (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Moderate, 1 worker | 1.069 | 84.2 | 0.546 | 633% | 332.1 | 1 | 27.95 |
| Moderate, 2 workers | 1.082 | 213.6 | 0.533 | 512% | 332.4 | 2 | 27.95 |
| Moderate, 4 workers | 1.078 | 210.8 | 0.555 | 351% | 332.2 | 3 | 27.95 |
| Representative, 2 workers | 1.099 | 297.0 | 1.642 | 607% | 384.4 | 2 | 82.49 |

The largest observed FFmpeg thread count was 57. Available memory dipped
to 4.18 GiB in the representative profiles, using the host counters.
The sampler consumed around half a CPU second per moderate run. That and
the longer representative passes support keeping resource observation
separate from primary latency trials. A paired comparison can measure its
effect on latency. The role-specific samples include the dedicated
PostgreSQL tree and mark unavailable macOS per-process disk I/O as unknown.

### Threats to validity

This is a one-host baseline. The runtime reported battery power throughout
and returned no thermal-limit values. One-minute host load observations
ranged from 2.75 to 145.16 and include benchmark and other activity.
Representative block medians ranged widely. The first block's median was
25.11 s and the third block's was 40.86 s across the three worker counts.
The balanced ordering spreads worker-count comparisons across this drift.
Reference and HTTP groups ran later in the same session, and differences
between their medians and the engine group also reflect separate
measurement windows and environmental periods.

## Follow-up experiments

The near-two-second first-root wait warrants varying worker polling at fixed
arrival phases while recording query rates and database load. The increase
in aggregate FFmpeg time under concurrency warrants varying worker count and
encoder threads as separate factors under stable power and thermal
conditions. Per-task time and resource samples can help distinguish changes
in the encode workload from effects of shared CPU, memory, and storage.
The short claim, publication and completion intervals put queue-history,
wide-fan-in and registry scaling behind those targeted experiments for this
workload. Those costs can change with catalog size or a different graph.
Sustained multi-workflow throughput, 120-second and 4K inputs, hardware
acceleration and local inference contention remain separate research work.
