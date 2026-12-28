# ADR 007 — Local workflow API and legacy aliases

## Status

Implemented in Milestone 6C.

## Decision

- Submit HTTP workflows through the same transaction and contract validation
  used for Python submissions. Route the synchronous thumbnail compatibility
  endpoint through bounded polling of a persisted job. Keep execution,
  heartbeats, outcome reporting, and publication in independent workers.
- Use additive aliases. A new compatibility upload aliases its managed
  artifact UUID. Adopt old on-disk uploads on demand under a transaction
  lock scoped to the upload. A job alias pins upload, operation fingerprint,
  and one-second timestamp to a workflow. Concurrent requests share queued,
  running, or successful results. Expired or failed attempts retain their
  own history within that workflow. A new submission after terminal failure
  can get a fresh workflow ID.
- Retain historical job IDs, rows, and JPEGs. The standalone worker becomes
  a finite drain for confirmed queued thumbnail jobs. Resolve prior running
  jobs through operator review before replay.
- Use read-only snapshots for status and the official publication predicate
  for artifact reads. Bind the API to loopback for development. The API
  considers storage roots and worker registries operator-controlled and
  returns UUID handles to clients.

## Alternatives and trade-offs

Continuing direct FFmpeg calls in FastAPI would require a separate lifecycle
and outcome model. A synchronous compatibility adapter has a bounded wait
and retains a durable job to inspect if the client's wait elapses.

Eagerly importing old files would require copying every upload during
cutover, including files users never reference again. Lazy adoption costs
one copy on first use, and the alias makes subsequent submissions reusable.
New uploads use one managed copy up front. Importing old jobs as workflow
attempts would require inventing lease and publication history, so the
historical table remains a read path and transition queue.

JSON and multipart limits are enforced on the request stream. Published
bytes are served through Starlette file responses after managed-path,
namespace, and size checks. Local filesystem ownership and offline repair
remain deployment assumptions. Public deployment adds authentication,
authorization, tenant isolation, and aggregate quotas.
[API and migration runbook](../architecture/workflow-api.md)
