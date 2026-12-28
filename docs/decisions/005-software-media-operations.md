# ADR 005 — Software media operations and runtime preflight

## Status

Implemented in Milestone 6A.

## Decision

- Introduce revision 1 contracts for thumbnail, compression, and trim as
  ordinary artifact operations. Add a declarative strict ordering rule for
  required numeric parameters so trim's interval can be rejected at submission.
  The rule participates in the fingerprint when present. Defaults follow the
  existing contract revision policy.
- Accept a bounded local MP4/MOV input policy with explicit stream, timing,
  and metadata constraints. Produce one JPEG or H.264/AAC MP4 with fixed
  software settings and verify the generated media in attempt staging.
  Re-encode trimmed video and audio after an accurate seek.
- Let the trusted registry factory validate FFmpeg and FFprobe before
  capability-aware claiming. Give each invocation a wall-clock deadline and
  bounded diagnostic capture. Classify explicit timeouts as retryable under
  the existing attempt budget. Configuration failure during an attempt stops
  the worker and lets independent lease recovery handle ownership.
- Return the same named outputs used by synthetic artifact handlers. Keep
  independent publication copies and the current lease-authorized completion
  transaction. The standalone thumbnail queue continues to use its existing
  worker and storage.

## Alternatives and trade-offs

- Validation in the trim handler alone would claim an attempt for an interval
  the system can reject from the submission. An arbitrary validation callback
  would require compatibility policy for opaque code. The ordered-pair
  declaration expresses the rule in data and can share the existing fingerprint
  calculation.
- FFmpeg format autodetection and automatic stream selection cover more files
  but leave ambiguity around chosen streams, rotation, secondary tracks, and
  external inputs. Explicit file demuxing and mappings trade breadth for
  predictable output. The documented policy can expand in a later contract
  revision.
- Stream copy can save work, while arbitrary clip boundaries would depend on
  keyframe placement and audio packet timing. Decoding and re-encoding use a
  stable software baseline and make the frame-based timing policy enforceable.
  File-size savings and acceleration can be measured separately.
- Per-task startup checks delay discovery of a misconfigured worker until the
  workflow has spent an attempt. The registry factory checks once per process.
  Tool and filesystem failures can still arise after preflight. A failed
  executable launch leaves a recoverable lease, and the attempt still counts
  under the current budget.

See [Production Media Operations](../architecture/media-operations.md) for the
format, timing, and configuration details and [ADR 004](004-worker-admission-and-storage-binding.md)
for admission and storage binding.
