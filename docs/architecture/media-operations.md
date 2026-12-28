# Production Media Operations

Milestone 6A runs FFmpeg media operations in the artifact-aware workflow
engine. Register a local video as a managed `video` source, submit a validated
DAG, and start a worker with the production registry. A task can bind another
task's official `video` output directly to its own `video` input.

## Revision 1 contracts

All three operations require the `video` input slot with artifact type `video`.
Time parameters accept finite seconds and are rounded to six decimal places
at execution. The bounds in the table are inclusive at submission.

| Operation | Named output and artifact type | Parameters |
|---|---|---|
| `media.thumbnail` | `image`, `image/jpeg` | `timestamp_seconds` is a number in `[0, 86400]`. Default `0`. The executed timestamp must precede the video end. |
| `media.compress` | `video`, `video` | `crf` is an integer in `[0, 51]`, default `23`. `max_height` is optional and is an integer in `[2, 2160]`. `preserve_audio` is a boolean, default `true`. |
| `media.trim` | `video`, `video` | `start_seconds` and `end_seconds` are required numbers in `[0, 86400]`, with `start_seconds < end_seconds`. Runtime checks require the rounded interval to fit within the source video. |

`media.operations.CONTRACTS` supplies declarations for semantic validation
and submission without launching tools. `media.operations.create_operations()`
preflights a worker and returns `ArtifactOperation` objects with those
definitions. A production registry claims only work pinned to its operation
ID, revision, and fingerprint. The fingerprint includes trim's strict ordering
rule. Defaults live in the handlers and form part of revision 1 semantics.
Version changes follow the [contract revision policy](workflow-artifacts.md#contract-revision-policy).

## Input policy

- The source is a nonempty local regular file in managed storage. The MOV
  demuxer reads QuickTime MOV (`qt  `) or MP4 with major brand `isom`, `iso2`,
  `iso4`, `iso5`, `iso6`, `avc1`, `mp41`, `mp42`, or `M4V `.
- Exactly one video stream is required. It must be H.264, HEVC or MPEG-4
  Part 2 with 8-bit `yuv420p` pixels, dimensions of 2–4096 pixels per side,
  and progressive or unspecified field order. Square pixels and unspecified
  sample aspect ratios are accepted. Cover images, alternate video angles,
  subtitles, and additional tracks such as timecode data are rejected.
- Audio is optional. A single mono or stereo AAC or 16-bit signed PCM
  (`pcm_s16le`, `pcm_s16be`) track at 8–192 kHz is accepted if its start and
  end align with the video within the timing tolerances below. The full input
  layout is checked even when compression drops audio or a thumbnail only
  uses video.
- Rotation and display matrices, stereoscopic or spherical video, known HDR,
  non-square pixels, interlaced video and explicit full range are rejected.
  Accepted color metadata is unspecified or among the limited SDR values
  in the validator. Unknown field order and missing color/aspect metadata
  are treated as ordinary progressive SDR square-pixel media.
- Average frame rate is required and must be 1–120 fps. The same bounds apply
  to nominal frame rate when present. Stream and container durations must be
  readable, positive, and at most 24 hours. The file starts near zero and
  stream/container end times must agree within the timing budget. Unknown
  durations, offset tracks, and timestamp discontinuities that violate these
  checks fall outside this policy. VFR is accepted when the reported metadata
  and generated results meet the same rules. The build preserves frame
  timestamps where supported by FFmpeg and MP4 and applies no forced CFR
  conversion.

## Encoding and timing

Thumbnail generation accurately seeks on the file-relative presentation
timeline and selects the first decodable video frame at or after the requested
timestamp within a window of `max(100 ms, two frame periods)`. A request just
before the reported stream end can fail if the final frame's presentation time
has already passed. The output is one JPEG at native dimensions, encoded using
MJPEG at quality `3` with `yuvj420p`. Verification checks the JPEG markers,
codec, dimensions, and one decoded frame.

Compression and trimming use software `libx264` at preset `medium` and
`yuv420p` inside MP4 with fast start. Trimming uses CRF `23` and input-side
accurate seek with re-encoding and an output duration limit. It selects the
decoded interval starting at the request and stops at the requested length.
The minimum interval is `max(100 ms, two frame periods)`. Precision depends on
the available frame timestamps. Revision 1 validates the resulting timeline
within a frame-based tolerance and offers a time-based clip, with frame-exact
editing and unusual VFR timelines outside its guarantees.

Compression caps the height at the smaller of source height and `max_height`
when supplied. It rounds height down to even and rounds proportional width to
the nearest even value within the source dimensions. Trimming uses the same
even-dimension rule at native size. Extreme aspect ratios and height caps that
cannot produce at least 2×2 usable pixels fail explicitly. File size depends
on source encoding, media content, and settings. Some outputs are larger than
their inputs.

Both operations preserve eligible source audio by default, transcoding it to
AAC at 48 kHz with the same channel count and a 128 kb/s target. The
`preserve_audio=false` compression option drops audio. A silent source stays
silent. Validation checks the MP4 brand, H.264/yuv420p, even requested
dimensions, stream layout, audio codec and channel count, sample rate, and
duration. Chapter and global metadata are dropped from encoded MP4s.

The frame period uses the slower of the reported average and nominal rates
when both are available. The base timing tolerance is
`max(50 ms, one frame period + 20 ms)`. Source video start may differ from
container start by up to this tolerance, with a 2 ms allowance for negative
rounding. Compare source stream end and container duration with an additional
50 ms for muxing or audio delay. For generated MP4s, both the video stream
duration and its file-relative end must match the expected duration within
the base tolerance. Container and audio duration get the additional 50 ms
allowance. The expected duration is the input video end relative to the
container start for compression and `end_seconds - start_seconds` for
trimming.

MP4 inspection verifies headers and selected stream/timing metadata.
FFmpeg reports decode errors during processing. Full output decoding is
limited to small automated fixtures. Whole-file integrity checks and content
digests are separate concerns.

## Worker preflight and subprocesses

Install FFmpeg and FFprobe in a macOS or Linux worker environment. The
demonstration and test suite use FFmpeg and FFprobe 8.1.2. Required encoders
are software `libx264`, `aac`, and `mjpeg`. Preflight checks program identity,
encoding and decoding support, the resize filters, the MOV input demuxer,
JPEG inspection support, and MP4 and image2 output muxers. The demo fixture
generator also uses FFmpeg's `lavfi` input for color fields and a test tone.

| Worker environment variable | Default |
|---|---|
| `MEDIAQUEUE_FFMPEG` | `ffmpeg` on the worker's PATH |
| `MEDIAQUEUE_FFPROBE` | `ffprobe` on the worker's PATH |
| `MEDIAQUEUE_FFMPEG_TIMEOUT_SECONDS` | `300` seconds per invocation |
| `MEDIAQUEUE_FFPROBE_TIMEOUT_SECONDS` | `15` seconds per invocation |

Executable overrides can name an executable on PATH or give its path.
Timeouts accept finite values in `(0, 86400]` and are controlled by the
operator. Both commands use argument lists and disabled stdin. The input
protocol whitelist permits local files, and the MOV demuxer runs with
external track references and absolute alias paths disabled. The handler
supplies explicit stream mappings, codecs and muxers for extensionless paths.
Only bounded typed parameters can influence FFmpeg arguments. Outputs use
`ArtifactContext.output_path()` and FFmpeg runs with `-n`.

`MediaTools` discovers and validates executables and runs the two commands.
`run_tool()` drains stdout and stderr together, caps stdout at 256 KiB, and
retains the last 8 KiB of stderr. `parse_probe_json()`, `inspect_video()`,
and `inspect_jpeg()` parse and check actual media. A timeout kills the owned
subprocess group, reaps the direct child, and closes its pipes. A worker killed
abruptly can leave a process or staging files behind. Recovery fences official
publication using the attempt lease. Wait for stale processes to exit before
offline cleanup.

| Condition | Worker and attempt behavior |
|---|---|
| Invalid contract parameters | Submission fails before a workflow is recorded. |
| Invalid file, unsupported layout, out-of-range interval, deterministic tool failure, or output-contract violation | The engine records a permanent attempt failure and skips dependent tasks. |
| FFmpeg or FFprobe timeout | The engine records a transient failure and can retry with fresh staging up to its attempt budget. Review the worker timeout when repeated attempts hit the same limit. |
| Missing binary, encoder, or invalid runtime configuration at startup | The registry factory raises an error before a worker can claim. |
| Executable launch failure after a successful preflight | The worker exits with a configuration error. Independent recovery handles the running attempt when its lease expires. An expired attempt counts against the existing budget. |
| PostgreSQL or outcome-persistence failure | Existing connection, lease, and ambiguous-commit handling applies. Detailed media errors stay in worker logs, with bounded failure descriptions in PostgreSQL. |

The engine keeps heartbeats active during probing, processing, preparation,
and outcome reporting. When verification succeeds, the handler returns named
outputs. The engine prepares independent read-only copies and uses its
existing lease-authorized transaction to publish them, record attempt and
task success, and release dependents.
[FFmpeg documentation](https://ffmpeg.org/ffmpeg.html)
[MOV demuxer options](https://ffmpeg.org/ffmpeg-formats.html)
[Protocol options](https://ffmpeg.org/ffmpeg-protocols.html#Protocol-Options)
[FFprobe documentation](https://ffmpeg.org/ffprobe.html)

## Run and inspect the demonstration

Use a dedicated local PostgreSQL database for the demo and a development
role that can create databases. The commands below assume local PostgreSQL
credentials are already configured.

```bash
createdb mediaqueue_media_demo
export DATABASE_URL='dbname=mediaqueue_media_demo'
for migration in db/00[3-6]_*.sql; do
  psql "$DATABASE_URL" -X --single-transaction -v ON_ERROR_STOP=1 -f "$migration" || exit 1
done

root="$PWD/data/media-demo"
python -m workflow_cli bind-storage --storage-root "$root"
python -m examples.media_workflow --storage-root "$root"
```

The example generates a four-second source with red then blue frames and a
test tone. It opens the local file, calls `register_source_artifact()`, and
uses `save_artifact_workflow()` to submit the tasks together.

```python
specs = [
    TaskSpec("compress", "media.compress", {"video": SourceRef(source_id)}, {"max_height": 120}),
    TaskSpec("trim", "media.trim", {"video": TaskOutputRef("compress", "video")},
             {"start_seconds": 2, "end_seconds": 3.5}),
    TaskSpec("thumbnail", "media.thumbnail", {"video": TaskOutputRef("trim", "video")},
             {"timestamp_seconds": 0.5}),
]
workflow_id = save_artifact_workflow(database_url, specs, CONTRACTS)
```

Pass `--source /absolute/path/to/video` to register an operator-supplied file.
Set `--start-seconds`, `--end-seconds`, and `--timestamp-seconds` for that
source's timeline. The example prints source properties, the final workflow
status, attempt numbers and durations, and each official file's ID, path,
size, and probed properties.

To use a separate production worker, submit the same example with
`--submit-only`, then run the CLI worker. In a separate terminal with the
same `DATABASE_URL`, run lease recovery as needed.

```bash
workflow_id=$(python -m examples.media_workflow --storage-root "$root" --submit-only)
python -m workflow_cli worker --queue artifact --registry media.operations:create_operations \
  --storage-root "$root" --worker-id media-1

# In the recovery process
python -m workflow_cli recover --poll-seconds 2
```

After the worker finishes the chain, run the read-only inspection commands.

```bash
python -m workflow_cli unavailable --queue artifact --registry media.operations:create_operations
python -m examples.media_workflow --storage-root "$root" --inspect "$workflow_id"
python -m workflow_cli reconcile --storage-root "$root"
```

`get_published_artifact(database_url, storage, workflow_id, task_id, output_name)`
retrieves the same official outputs from Python. The CLI reconciliation
report inventories files. Follow the offline procedure before moving a
candidate directory.
[Workflow operations runbook](workflow-operations.md)
[Offline orphan cleanup](workflow-artifacts.md#offline-orphan-cleanup)
