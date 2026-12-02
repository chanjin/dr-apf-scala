# DR-APF Scala

Scala implementation workspace for defect repair research. The project keeps the Stateless Agentless baseline and APF-AJD collaboration as separate implementations. APF-AJD may build on stable low-level capabilities, but it does not inherit Agentless orchestration, prompts, memory policy, or experiment policy.

## Initial scope

The first milestone is an Agentless S0 workflow with versioned JSON-compatible stage contracts, a fixed workflow sequence, and per-run configuration and evidence artifacts. It must distinguish generated patch candidates from validated repairs; fixture or mock output is never accepted as a repair.

The existing APF-AJD YAML/Jinja artifacts are copied under `specs/` and `prompts/` as source specifications and prompt templates. Agentless has its own separate baseline at `implementations/agentless/workflow/s0.yaml`. Render Jinja with a Jinja-compatible JVM engine, then parse the rendered YAML with a YAML library into typed Scala models. Scala's source parser is for Scala syntax; it is not the YAML/Jinja parser. The runtime should validate the DSL and dispatch only named, registered stage handlers. YAML must not be allowed to select arbitrary Scala methods or shell commands.

## Layout

- `implementations/agentless/`: Stateless S0 contracts, fixed orchestration, and adapters.
- `implementations/apf_ajd/`: future APF/AJD specification-driven collaboration and its independent policies.
- `shared/`: only proven low-level behavior with a stable contract used by both implementations.
- `specs/`: APF/AJD specifications and workflow YAML/Jinja source artifacts.
- `prompts/`: prompt request templates, retained as Jinja/JSON.

The root repository currently remains the Python research repository. This directory is a local Scala project scaffold; publishing it as the independent `dr-apf-scala` Git repository requires creating/connecting that remote separately.

## Build

The CLI is defined in `project.scala` for scala-cli. From this directory, run `scala run . -- --help` after scala-cli can access its dependency cache.

## Research constraints

- Keep Agentless and APF-AJD orchestration, prompts, memory rules, and experiment policies separate.
- Preserve stateless, reproducible S0 runs and record each implementation's config and artifacts.
- Do not commit datasets, workspaces, run logs, embedding caches, model files, or secrets.
- Extract code into `shared/` only after both implementations demonstrate the same behavior and stable interface.
