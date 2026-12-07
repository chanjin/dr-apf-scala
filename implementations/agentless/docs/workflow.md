# Agentless S0: Single Defect Repair

This document is generated from `AgentlessS0.stages` during the build. The Scala composition is the executable source of truth.

The run is stateless and sequential. A proposed patch is only a candidate; it becomes a repair result only when application, verification, and maintainer integration evidence support that decision.

| # | Stage | Processing | Inputs | Outputs | Effects |
|---:|---|---|---|---|---|
| 1 | `task.validate` | Validate and normalize the defect report into a TaskSpec. | TaskSpec | ValidatedTaskSpec | Pure validation; no repository or network access. |
 2 | `repository.prepare` | Resolve the requested repository at its immutable base commit. | ValidatedTaskSpec | BaseRepository | Git and local cache access. |
 3 | `repository.inspect` | Build a source tree and rank code chunks with local Ollama embeddings. | BaseRepository, ValidatedTaskSpec | RepositorySnapshot, SemanticFileCandidates | Read-only repository inspection and local Ollama /api/embed calls. |
 4 | `localization.propose` | Ask the configured LLM to rank files and then symbols from the merged file and embedding candidates. | ValidatedTaskSpec, RepositorySnapshot, SemanticFileCandidates | LocalizationProposal | Two local Ollama /api/chat calls; on failure, persist a manual response packet. |
 5 | `localization.validate` | Reject paths or symbols that were absent from the supplied context. | LocalizationProposal, RepositorySnapshot | LocalizationReport | Pure validation. |
 6 | `work_order.create` | Turn validated localization into a bounded repair assignment. | ValidatedTaskSpec, LocalizationReport | WorkOrder | Pure transformation. |
 7 | `developer.workspace` | Create an isolated workspace from the base repository. | BaseRepository, ValidatedTaskSpec | DeveloperRepository | Filesystem and Git worktree mutation in the run workspace. |
 8 | `patch.propose` | Ask the LLM for a bounded patch using the issue and localized context. | WorkOrder, DeveloperRepository | PatchProposal | HTTP request to the configured LLM endpoint. |
 9 | `patch.apply_verify` | Apply the proposal and collect static verification evidence. | PatchProposal, DeveloperRepository, WorkOrder | AppliedPatch, VerificationReport | Patch application and configured local checks. |
 10 | `maintainer.integrate` | Review the submission against the base and work order, then decide. | BaseRepository, Submission, WorkOrder | IntegrationReport, MaintainerDecision | Integration checks; no benchmark success without recorded evidence. |

## Data flow

`TaskSpec → ValidatedTaskSpec → BaseRepository + RepositorySnapshot → FileCandidates + SemanticFileCandidates → SymbolLocalizationProposal → ValidatedLocalizationReport → WorkOrder → DeveloperRepository + PatchProposal → AppliedPatch + VerificationReport → Submission → IntegrationReport → MaintainerDecision`

Localization references are checked against the exact repository snapshot and extracted declaration outline. Semantic file ranking uses local Ollama embeddings. If a local chat call fails, the runner saves the request and response schema for manual completion; a supplied response is validated before WorkOrder creation. Development occurs in an isolated workspace. Final acceptance requires a real patch and recorded verification/integration evidence; model output alone is not evidence.
