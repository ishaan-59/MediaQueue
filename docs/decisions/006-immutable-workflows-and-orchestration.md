# ADR 006 — Immutable workflows and higher-level orchestration

## Status

Proposed architecture for future intelligent orchestration.

## Decision

Keep executing DAGs immutable. A future orchestrator can submit an analytical
workflow, read official timestamped observations or media artifacts, evaluate
them against user intent, and then submit another analytical or editing
workflow. It can rank candidates, ask for clarification, or stop when an
execution or inference budget is exhausted. Its session state, decision
history, confidence, and model provenance belong above the workflow engine.
Model tools use declared operation contracts and the workflow service API.

Runtime DAG mutation would complicate ownership, dependency readiness,
retry semantics, and the meaning of an already-terminal workflow. One large
precomputed graph can work when every operation is known up front. Separate
workflows accommodate decisions that depend on their official results.

## Cross-workflow artifact references

| Option | Implications |
|---|---|
| Dedicated published-artifact reference | A consumer can pin an artifact UUID and link directly to its producing workflow, task, and attempt. Submission would verify successful publication, catalog ownership and permission, and hold a durable foreign key. Existing storage can serve the same immutable bytes. |
| Unified artifact catalog | One identity space could represent registered sources, published outputs, and future analytical media. Migrating existing references and publication checks would require a larger compatibility effort. |
| Promote an official output to a source | A controlled promotion would preserve the existing source binding API. A new copy costs I/O and storage. Shared bytes would require explicit ownership, provenance, and retention rules to avoid premature cleanup. |

Start future design work with scoped references to official published
artifacts. Evaluate authorization and parent/consumer lifetime before exposing
them. An official result referenced by another workflow would need retention
protection during submission, retries, and cleanup. Never make a staging path
or an unscoped task ID a cross-workflow reference. Milestone 6C retains the
existing named within-workflow bindings and registered source references.
