# Agentless S0

Agentless is a fixed, Stateless pipeline for one task. It owns its orchestration, prompts, schemas, candidate policy, experiment profile, and run artifacts. It has no role-agent authority, autonomous workflow selection, or cross-task memory.

`workflow/s0.yaml` is the baseline sequence. Each operation name must resolve through an explicit registry in Scala; the DSL cannot name arbitrary methods or commands. Outputs are versioned JSON-compatible artifacts. A generated candidate becomes a repair only after patch application and configured validation evidence are recorded.

Implementation order: typed task/artifact contracts, DSL loading and validation, deterministic repository context, localization adapters, bounded patch generation, then isolated validation and result selection. Keep generated run data under this implementation and out of Git.
