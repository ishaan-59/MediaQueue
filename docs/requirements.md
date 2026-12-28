# MediaQueue Project Scope

MediaQueue is a multimodal, AI-assisted media understanding and workflow
execution platform. Its long-term goal is to identify moments in audio and
video, interpret editing intent, and return media grounded in the source.
A request such as finding a reaction after a boss fight can require visual
and audio event recognition, temporal localization, candidate ranking, and
then choosing a frame or clip.

## Execution foundation

The implemented foundation validates immutable DAGs and named artifact
bindings, persists complete workflows in PostgreSQL, and admits tasks to
independent workers with matching operation contracts. Renewable leases,
bounded retries, recovery, attempt staging, and authorized publication protect
the official outputs. Production workers support local thumbnail generation,
compression, and trimming. Concurrent media processing and fault recovery
have been verified with independent processes.

Milestone 6C adds managed source upload, contract discovery, structured
workflow submission, logical status, attempt history, and official artifact
retrieval to the local FastAPI service. It routes new compatibility thumbnail
requests through the same execution engine while retaining historical jobs
and files.

## Planned architecture

```mermaid
flowchart TD
    UI["User interface (planned)"] --> NL["Natural-language request (planned)"]
    NL --> AI["AI orchestration (planned)"]
    AI --> Analysis["Analysis workflow (planned)"]
    AI --> Editing["Structured editing workflow"]
    Analysis --> API["Workflow service API"]
    Editing --> API
    API --> Catalog["Validation and PostgreSQL persistence"]
    Catalog --> Engine["Capability-aware execution engine"]
    Engine --> Media["Media workers"]
    Engine --> Inference["Inference workers (planned)"]
    Media --> Store["Managed artifact storage"]
    Inference --> Store
    Store --> Observations["Official structured analysis results (planned)"]
    Observations --> AI
```

The intelligence layer will choose the work and its typed parameters. The
execution layer will validate and run it. Planned analysis includes audio
extraction, timestamped speech transcription, frame sampling, scene and
event detection, audio event recognition, visual reasoning, multimodal
temporal indexing, semantic retrieval, and candidate ranking.

Planned orchestration includes interchangeable model providers, intent
interpretation, structured tool selection, analysis-dependent editing,
iterative planning and replanning, persistent orchestration state,
confidence and ambiguity handling, inference and execution budgets, model
provenance, and evaluation of reasoning and tool selection. The provisional
design uses multiple immutable workflows. Official analytical results feed
the next planning decision. The workflow service validates the next
submission in the same way it validates a human client's submission.
[ADR 006](decisions/006-immutable-workflows-and-orchestration.md)

## Roadmap

| Stage | Scope |
|---|---|
| Execution foundation | Workflow API, independent media workers, local managed storage, and legacy execution consolidation |
| Experimental foundation | Instrument API, upload, validation, queueing, execution, publication, and recovery. Establish repeatable software-only benchmarks with critical-path and resource measurements. |
| Multimodal understanding | Structured audio and video observations, timestamped analysis, temporal indexing, and semantic retrieval |
| Orchestration | Model providers, intent and tool selection, iterative planning over completed results, and budgets |
| Product and research evaluation | Natural-language UI, ground-truth event localization, and software-only, model-only, simulated-inference, and integrated comparisons |

Public deployment requires authentication, resource quotas, tenant ownership
and isolation, and operational hardening. Cross-workflow artifact references
and persistent orchestration state are design proposals that need concrete
use cases and retention rules.
