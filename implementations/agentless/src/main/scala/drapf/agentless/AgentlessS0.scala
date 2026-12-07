package drapf.agentless

/** The reviewable, fixed single-task composition. Stage contracts are made explicit here. */
object AgentlessS0:
  final case class Stage(
      id: String,
      purpose: String,
      inputs: List[String],
      outputs: List[String],
      effects: String
  )

  val stages: List[Stage] = List(
    Stage("task.validate", "Validate and normalize the defect report into a TaskSpec.", List("TaskSpec"), List("ValidatedTaskSpec"), "Pure validation; no repository or network access."),
    Stage("repository.prepare", "Resolve the requested repository at its immutable base commit.", List("ValidatedTaskSpec"), List("BaseRepository"), "Git and local cache access."),
    Stage("repository.inspect", "Build a source tree and rank code chunks with local Ollama embeddings.", List("BaseRepository", "ValidatedTaskSpec"), List("RepositorySnapshot", "SemanticFileCandidates"), "Read-only repository inspection and local Ollama /api/embed calls."),
    Stage("localization.propose", "Ask the configured LLM to rank files and then symbols from the merged file and embedding candidates.", List("ValidatedTaskSpec", "RepositorySnapshot", "SemanticFileCandidates"), List("LocalizationProposal"), "Two local Ollama /api/chat calls; on failure, persist a manual response packet."),
    Stage("localization.validate", "Reject paths or symbols that were absent from the supplied context.", List("LocalizationProposal", "RepositorySnapshot"), List("LocalizationReport"), "Pure validation."),
    Stage("work_order.create", "Turn validated localization into a bounded repair assignment.", List("ValidatedTaskSpec", "LocalizationReport"), List("WorkOrder"), "Pure transformation."),
    Stage("developer.workspace", "Create an isolated workspace from the base repository.", List("BaseRepository", "ValidatedTaskSpec"), List("DeveloperRepository"), "Filesystem and Git worktree mutation in the run workspace."),
    Stage("patch.propose", "Ask the LLM for a bounded patch using the issue and localized context.", List("WorkOrder", "DeveloperRepository"), List("PatchProposal"), "HTTP request to the configured LLM endpoint."),
    Stage("patch.apply_verify", "Apply the proposal and collect static verification evidence.", List("PatchProposal", "DeveloperRepository", "WorkOrder"), List("AppliedPatch", "VerificationReport"), "Patch application and configured local checks."),
    Stage("maintainer.integrate", "Review the submission against the base and work order, then decide.", List("BaseRepository", "Submission", "WorkOrder"), List("IntegrationReport", "MaintainerDecision"), "Integration checks; no benchmark success without recorded evidence.")
  )

  /** Execute steps in the declared Scala order; adapters provide side effects. */
  trait Steps[Task, State]:
    def run(stage: Stage, task: Task, state: State): State

  def execute[Task, State](task: Task, initial: State, steps: Steps[Task, State]): State =
    stages.foldLeft(initial)((state, stage) => steps.run(stage, task, state))

  def documentation: String =
    val rows = stages.zipWithIndex.map { case (s, i) =>
      s"| ${i + 1} | `${s.id}` | ${s.purpose} | ${s.inputs.mkString(", ")} | ${s.outputs.mkString(", ")} | ${s.effects} |"
    }.mkString("\n")
    s"""# Agentless S0: Single Defect Repair

       |This document is generated from `AgentlessS0.stages` during the build. The Scala composition is the executable source of truth.
       |
       |The run is stateless and sequential. A proposed patch is only a candidate; it becomes a repair result only when application, verification, and maintainer integration evidence support that decision.
       |
       || # | Stage | Processing | Inputs | Outputs | Effects |
       ||---:|---|---|---|---|---|
       |$rows
       |
       |## Data flow
       |
       |`TaskSpec → ValidatedTaskSpec → BaseRepository + RepositorySnapshot → FileCandidates + SemanticFileCandidates → SymbolLocalizationProposal → ValidatedLocalizationReport → WorkOrder → DeveloperRepository + PatchProposal → AppliedPatch + VerificationReport → Submission → IntegrationReport → MaintainerDecision`
       |
       |Localization references are checked against the exact repository snapshot and extracted declaration outline. Semantic file ranking uses local Ollama embeddings. If a local chat call fails, the runner saves the request and response schema for manual completion; a supplied response is validated before WorkOrder creation. Development occurs in an isolated workspace. Final acceptance requires a real patch and recorded verification/integration evidence; model output alone is not evidence.
       |""".stripMargin
