package drapf.agentless

import RuntimePorts.*
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path}
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

object RepairPipeline:
  final case class Check(name: String, status: String, detail: String = "")
  final case class TestResult(status: String, resolved: Option[Boolean], detail: String)
  final case class RepairResult(
      developerWorkspace: Path,
      unifiedDiff: String,
      changedPaths: Vector[String],
      rootCause: String,
      staticChecks: Vector[Check],
      testResult: TestResult,
      finalStatus: String
  )
  private final case class RepairCheckpoint(
      developerWorkspace: Path,
      unifiedDiff: String,
      changedPaths: Vector[String],
      rootCause: String,
      staticChecks: Vector[Check],
      fileHashes: Map[String, String]
  )

  private val mapper = JsonMapper.builder().build()
  private val schema = mapper.readTree(
    """{"type":"object","additionalProperties":false,"required":["root_cause_hypothesis","unified_diff","regression_test_rationale","uncertainty"],"properties":{"root_cause_hypothesis":{"type":"string"},"unified_diff":{"type":"string"},"regression_test_rationale":{"type":"string"},"uncertainty":{"type":"string"}}}"""
  )

  def run(
      localized: LocalizationRun,
      llm: ChatModel,
      workspaceRoot: Path,
      taskDataset: String,
      manualResponse: Option[Path] = None,
      onStage: (String, String, String) => Unit = (_, _, _) => (),
      testEvaluator: (String, String, String, Path) => TestResult = runSweBench,
      onLlmArtifact: LlmArtifact => Unit = _ => ()
  ): RepairResult =
    val task = localized.task
    val developer = inStage("developer.workspace", onStage)(prepareDeveloperWorkspace(localized.baseRepository, task, workspaceRoot))
    val context = inStage("developer.context", onStage) { localized.workOrder.allowedPaths.flatMap { path =>
      try Some((path, Files.readString(safePath(developer, path), StandardCharsets.UTF_8).take(12000)))
      catch case _: Exception => None
    }}
    require(context.nonEmpty, "WorkOrder paths did not produce readable developer context")
    val request = patchRequest(task, localized, context)
    var patchResponse = inStage("patch.propose", onStage)(callForPatch(llm, request, task.taskId, workspaceRoot, manualResponse, onLlmArtifact))
    val rawPatch = patchResponse.path("unified_diff").asText("")
    val (changed, patchFile, patch) = inStage("patch.apply", onStage) {
      val file = workspaceRoot.resolve(task.taskId).resolve("patch.diff")
      Files.createDirectories(file.getParent)
      def validate(candidate: String): (Vector[String], String) =
        require(candidate.trim.nonEmpty, "LLM returned an empty unified diff")
        val paths = changedPaths(candidate)
        require(paths.nonEmpty, "Patch contains no changed paths")
        val escaped = paths.filterNot(localized.workOrder.allowedPaths.toSet)
        require(escaped.isEmpty, s"Patch changes paths outside the WorkOrder: ${escaped.mkString(", ")}")
        val normalized = normalizeUnifiedDiff(candidate, developer)
        Files.writeString(file, normalized, StandardCharsets.UTF_8)
        // Run whitespace validation before leaving the correction loop so the LLM
        // can repair malformed additions instead of failing after patch application.
        git(developer, Vector("apply", "--check", "--whitespace=error", file.toAbsolutePath.toString))
        // Apply to the isolated developer worktree and parse changed Python files
        // before accepting the proposal. Syntax errors become correction feedback.
        git(developer, Vector("apply", file.toAbsolutePath.toString))
        try
          validatePythonSyntax(developer, paths)
        catch
          case error: Exception =>
            git(developer, Vector("reset", "--hard", task.baseCommit))
            git(developer, Vector("clean", "-fd"))
            throw error
        (paths, normalized)

      def validateWithCorrection(candidate: String, correctionsUsed: Int): (Vector[String], String) =
        try validate(candidate)
        catch
          case error: Exception if correctionsUsed < 2 =>
            onStage("patch.propose", "running", s"패치 검증 오류를 전달해 로컬 LLM에 수정 요청을 보냅니다 (${correctionsUsed + 1}/2).")
            val retryRequest = request.deepCopy[ObjectNode]()
            val feedback = retryRequest.path("input").asInstanceOf[ObjectNode].putObject("patch_validation_feedback")
            feedback.put("previous_unified_diff", candidate)
            feedback.put("validation_error", Option(error.getMessage).getOrElse(error.toString))
            feedback.put("instruction", "Return a complete corrected unified diff. Copy context lines exactly from the supplied source excerpt, include unchanged context after each changed block, do not invent tests or identifiers, and ensure hunk line numbers and counts match. End the diff with a newline. For every changed Python file, check matching parentheses, brackets, and braces, commas between tuple/list/dict entries, and valid indentation; fix any Python AST syntax error in validation_error.")
            patchResponse = inStage("patch.propose", onStage) {
              callForPatch(llm, retryRequest, task.taskId, workspaceRoot, None, onLlmArtifact, attempt = correctionsUsed + 2)
            }
            validateWithCorrection(patchResponse.path("unified_diff").asText(""), correctionsUsed + 1)
          case error: Exception =>
            val manualDir = workspaceRoot.resolve(task.taskId).resolve("manual-llm")
            Files.createDirectories(manualDir)
            val retryRequest = request.deepCopy[ObjectNode]()
            val input = retryRequest.path("input").asInstanceOf[ObjectNode]
            val feedback = input.putObject("patch_validation_feedback")
            feedback.put("previous_unified_diff", candidate)
            feedback.put("validation_error", Option(error.getMessage).getOrElse(error.toString))
            feedback.put("instruction", "Return a complete corrected unified diff. Keep all changes within WorkOrder.allowed_paths, copy exact context lines before and after each changed block, and end the diff with a newline. Fix all Python AST syntax errors, including unmatched parentheses/brackets/braces and missing commas between tuple, list, or dictionary entries.")
            val prompt = s"""Perform the `patch.propose` task. Return exactly one JSON object matching the supplied schema.
                          |REQUEST JSON
                          |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(retryRequest)}
                          |RESPONSE JSON SCHEMA
                          |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(schema)}""".stripMargin
            val packet = mapper.createObjectNode(); packet.put("step_id", "patch.propose")
            packet.set[JsonNode]("request", retryRequest); packet.set[JsonNode]("response_schema", schema); packet.put("prompt", prompt)
            val packetPath = manualDir.resolve("localization_request.json")
            val promptPath = manualDir.resolve("patch_propose_prompt.txt")
            Files.writeString(packetPath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(packet), StandardCharsets.UTF_8)
            Files.writeString(promptPath, prompt, StandardCharsets.UTF_8)
            val knowledge = mapper.createObjectNode(); knowledge.put("event_type", "patch_validation_failed"); knowledge.put("step_id", "patch.propose")
            knowledge.put("attempts", correctionsUsed); knowledge.put("validation_error", Option(error.getMessage).getOrElse(error.toString))
            knowledge.put("request_artifact", packetPath.toString)
            val knowledgePath = TaskKnowledgeLog.append(workspaceRoot, task.taskId, knowledge)
            onLlmArtifact(LlmArtifact("patch.propose", promptPath, None, Some(knowledgePath)))
            throw RuntimeException(s"Patch failed validation after $correctionsUsed LLM correction attempts: ${Option(error.getMessage).getOrElse(error.toString)}", error)

      val (paths, normalizedPatch) = validateWithCorrection(rawPatch, 0)
      git(developer, Vector("diff", "--check"))
      (paths, file, normalizedPatch)
    }
    val checks = inStage("patch.static_verify", onStage) { Vector(Check("git diff --check", "passed")) ++ changed.filter(p => p.endsWith(".py") && Files.isRegularFile(safePath(developer, p))).map { path =>
      val target = safePath(developer, path)
      process(Vector("python3", "-c", "import ast,pathlib,sys; ast.parse(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))", target.toString), developer, Duration.ofMinutes(2))
      Check("Python AST parse", "passed", path)
    }}
    val rootCause = patchResponse.path("root_cause_hypothesis").asText("")
    saveCheckpoint(task, workspaceRoot, developer, patch, changed, rootCause, checks)
    onStage("swebench.evaluate", "running", "SWE-bench Docker 평가 중")
    val tests = try testEvaluator(task.taskId, taskDataset, patch, workspaceRoot)
    catch
      case error: Throwable =>
        onStage("swebench.evaluate", "failed", Option(error.getMessage).getOrElse(error.toString))
        throw error
    onStage("swebench.evaluate", if tests.status == "blocked" then "blocked" else "completed", tests.detail)
    val finalStatus = inStage("maintainer.decide", onStage) {
      tests.status match
        case "passed" => "accepted"
        case "failed" => "rejected"
        case _ => "blocked"
    }
    if finalStatus == "blocked" then onStage("maintainer.decide", "blocked", "테스트 결과가 없어 최종 판정을 보류합니다.")
    val result = RepairResult(developer, patch, changed, rootCause, checks, tests, finalStatus)
    writeOutcome(task, workspaceRoot, result)
    result

  def canResumeEvaluation(task: TaskSpec, workspaceRoot: Path): Boolean = loadCheckpoint(task, workspaceRoot).nonEmpty

  /** Recover a checkpoint for runs created before checkpoint persistence was added.
    * The caller must establish from the persisted workflow record that static verification passed.
    */
  def restoreLegacyCheckpoint(task: TaskSpec, workspaceRoot: Path, staticChecksPassed: Boolean): Boolean =
    if !staticChecksPassed || canResumeEvaluation(task, workspaceRoot) then canResumeEvaluation(task, workspaceRoot)
    else
      val taskRoot = workspaceRoot.resolve(task.taskId)
      val developer = taskRoot.resolve(task.baseCommit.take(12)).resolve("developer")
      val patchFile = taskRoot.resolve("patch.diff")
      if !Files.isDirectory(developer) || !Files.isRegularFile(patchFile) then false
      else
        try
          val changed = git(developer, Vector("diff", "--name-only")).linesIterator.map(_.trim).filter(_.nonEmpty).toVector
          if changed.isEmpty then false
          else
            val patch = Files.readString(patchFile, StandardCharsets.UTF_8)
            val responseFile = taskRoot.resolve("llm-artifacts/patch_propose_response.json")
            val rootCause = if Files.isRegularFile(responseFile) then mapper.readTree(Files.readString(responseFile)).path("root_cause_hypothesis").asText("") else ""
            val checks = Vector(Check("git diff --check", "passed"), Check("Python AST parse", "passed", "기존 실행 기록에서 정적 검사 완료 확인"))
            saveCheckpoint(task, workspaceRoot, developer, patch, changed, rootCause, checks)
            true
        catch case _: Exception => false

  def resumeEvaluation(
      task: TaskSpec,
      cacheRoot: Path,
      workspaceRoot: Path,
      onStage: (String, String, String) => Unit = (_, _, _) => (),
      testEvaluator: (String, String, String, Path) => TestResult = runSweBench
  ): RepairResult =
    val checkpoint = loadCheckpoint(task, workspaceRoot).getOrElse(throw IllegalStateException("No valid patch/static-check checkpoint is available for test-only resume."))
    val developer = if Files.isDirectory(checkpoint.developerWorkspace) then checkpoint.developerWorkspace
      else restoreDeveloperWorkspace(task, cacheRoot, workspaceRoot, checkpoint)
    onStage("swebench.evaluate", "running", "저장된 패치로 SWE-bench 격리 테스트만 다시 실행합니다.")
    val tests = try testEvaluator(task.taskId, task.dataset, checkpoint.unifiedDiff, workspaceRoot)
    catch
      case error: Throwable =>
        onStage("swebench.evaluate", "failed", Option(error.getMessage).getOrElse(error.toString))
        throw error
    onStage("swebench.evaluate", if tests.status == "blocked" then "blocked" else "completed", tests.detail)
    val finalStatus = inStage("maintainer.decide", onStage) {
      tests.status match
        case "passed" => "accepted"
        case "failed" => "rejected"
        case _ => "blocked"
    }
    if finalStatus == "blocked" then onStage("maintainer.decide", "blocked", "테스트 결과가 없어 최종 판정을 보류합니다.")
    val result = RepairResult(developer, checkpoint.unifiedDiff, checkpoint.changedPaths,
      checkpoint.rootCause, checkpoint.staticChecks, tests, finalStatus)
    writeOutcome(task, workspaceRoot, result)
    result

  private def checkpointPath(task: TaskSpec, workspaceRoot: Path): Path = workspaceRoot.resolve(task.taskId).resolve("repair-checkpoint.json")

  private def saveCheckpoint(task: TaskSpec, workspaceRoot: Path, developer: Path, patch: String, changed: Vector[String], rootCause: String, checks: Vector[Check]): Unit =
    val node = mapper.createObjectNode(); node.put("task_id", task.taskId); node.put("repository", task.repository); node.put("base_commit", task.baseCommit)
    node.put("developer_workspace", developer.toAbsolutePath.normalize().toString); node.put("unified_diff", patch); node.put("root_cause", rootCause)
    val paths = node.putArray("changed_paths"); changed.foreach(paths.add)
    val results = node.putArray("static_checks")
    checks.foreach { check => val item = results.addObject(); item.put("name", check.name); item.put("status", check.status); item.put("detail", check.detail) }
    val hashes = node.putObject("file_hashes")
    changed.foreach(path => hashes.put(path, sha256(Files.readAllBytes(safePath(developer, path)))))
    val destination = checkpointPath(task, workspaceRoot)
    Files.createDirectories(destination.getParent)
    Files.writeString(destination, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node), StandardCharsets.UTF_8)
    val event = mapper.createObjectNode(); event.put("event_type", "repair_checkpoint_saved"); event.put("step_id", "swebench.evaluate")
    event.put("checkpoint_artifact", destination.toString); event.put("changed_path_count", changed.size); event.put("static_check_count", checks.size)
    TaskKnowledgeLog.append(workspaceRoot, task.taskId, event)

  private def loadCheckpoint(task: TaskSpec, workspaceRoot: Path): Option[RepairCheckpoint] =
    val path = checkpointPath(task, workspaceRoot)
    if !Files.isRegularFile(path) then None
    else
      try
        val node = mapper.readTree(Files.readString(path, StandardCharsets.UTF_8))
        val identityMatches = node.path("task_id").asText() == task.taskId && node.path("repository").asText() == task.repository && node.path("base_commit").asText() == task.baseCommit
        val developer = Path.of(node.path("developer_workspace").asText()).toAbsolutePath.normalize()
        val changed = node.path("changed_paths").elements().asScala.map(_.asText()).toVector
        val hashes = node.path("file_hashes")
        val expectedDeveloper = WorkspaceCleanup.developerPath(workspaceRoot, WorkspaceCleanup.TaskWorkspace(task.taskId, task.repository, task.baseCommit))
        val filesMatch = changed.nonEmpty && (!Files.isDirectory(developer) || changed.forall { relative =>
          val target = safePath(developer, relative)
          Files.isRegularFile(target) && hashes.path(relative).asText() == sha256(Files.readAllBytes(target))
        })
        if !identityMatches || developer != expectedDeveloper || !filesMatch || node.path("unified_diff").asText().trim.isEmpty then None
        else
          val checks = node.path("static_checks").elements().asScala.map(c => Check(c.path("name").asText(), c.path("status").asText(), c.path("detail").asText())).toVector
          Some(RepairCheckpoint(developer, node.path("unified_diff").asText(), changed, node.path("root_cause").asText(), checks, changed.map(p => p -> hashes.path(p).asText()).toMap))
      catch case _: Exception => None

  private def restoreDeveloperWorkspace(task: TaskSpec, cacheRoot: Path, workspaceRoot: Path, checkpoint: RepairCheckpoint): Path =
    val repoParts = task.repository.stripSuffix(".git").split("/", -1)
    require(repoParts.length == 2 && repoParts.forall(_.matches("[A-Za-z0-9_.-]+")), s"Invalid repository id: ${task.repository}")
    val cache = cacheRoot.toAbsolutePath.normalize().resolve(s"${repoParts(0)}__${repoParts(1)}.git")
    require(Files.isDirectory(cache), s"Shared Git mirror is missing: $cache")
    git(cache, Vector("cat-file", "-e", s"${task.baseCommit}^{commit}"))
    val taskWorkspace = WorkspaceCleanup.TaskWorkspace(task.taskId, task.repository, task.baseCommit)
    val developer = WorkspaceCleanup.developerPath(workspaceRoot, taskWorkspace)
    Files.createDirectories(developer.getParent)
    git(cache, Vector("worktree", "prune", "--expire", "now"))
    if !Files.exists(developer, LinkOption.NOFOLLOW_LINKS) then
      git(cache, Vector("worktree", "add", "--quiet", "--detach", developer.toString, task.baseCommit))
    require(!Files.isSymbolicLink(developer) && Files.isDirectory(developer) && Files.exists(developer.resolve(".git")), s"Unsafe developer worktree path: $developer")
    require(git(developer, Vector("rev-parse", "HEAD")).trim == task.baseCommit, "Developer worktree is not at the task base commit")
    val changed = changedPaths(checkpoint.unifiedDiff)
    require(changed.nonEmpty && changed == checkpoint.changedPaths, "Saved patch paths do not match the repair checkpoint")
    val patchFile = workspaceRoot.resolve(task.taskId).resolve("patch.diff")
    Files.createDirectories(patchFile.getParent)
    Files.writeString(patchFile, checkpoint.unifiedDiff, StandardCharsets.UTF_8)
    git(developer, Vector("apply", "--check", "--whitespace=error", patchFile.toAbsolutePath.toString))
    git(developer, Vector("apply", patchFile.toAbsolutePath.toString))
    git(developer, Vector("diff", "--check"))
    validatePythonSyntax(developer, changed)
    val hashesMatch = changed.forall { relative =>
      val expected = checkpoint.fileHashes.getOrElse(relative, "")
      expected.nonEmpty && sha256(Files.readAllBytes(safePath(developer, relative))) == expected
    }
    require(hashesMatch, "Rehydrated developer worktree does not match the saved repair checkpoint")
    developer

  private def sha256(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString

  private def writeOutcome(task: TaskSpec, workspaceRoot: Path, result: RepairResult): Unit =
    val outcome = mapper.createObjectNode(); outcome.put("event_type", "repair_outcome"); outcome.put("final_status", result.finalStatus)
    outcome.put("root_cause_hypothesis", result.rootCause); outcome.put("test_status", result.testResult.status); outcome.put("test_detail", result.testResult.detail)
    val failureStep = if result.finalStatus == "rejected" then "swebench.evaluate" else if result.finalStatus == "blocked" then "maintainer.decide" else ""
    val category = FailureDiagnostics.classify(result.finalStatus, failureStep, result.testResult.detail)
    outcome.put("failure_category", category.code); outcome.put("failure_category_label", category.label)
    outcome.put("next_action", category.nextAction)
    outcome.put("patch_artifact", workspaceRoot.resolve(task.taskId).resolve("patch.diff").toString)
    val paths = outcome.putArray("changed_paths"); result.changedPaths.foreach(paths.add)
    val checkResults = outcome.putArray("static_checks")
    result.staticChecks.foreach { check => val item = checkResults.addObject(); item.put("name", check.name); item.put("status", check.status); item.put("detail", check.detail) }
    TaskKnowledgeLog.append(workspaceRoot, task.taskId, outcome)

  private def inStage[A](id: String, onStage: (String, String, String) => Unit)(operation: => A): A =
    onStage(id, "running", "실행 중")
    try
      val result = operation
      onStage(id, "completed", "완료")
      result
    catch
      case error: Throwable =>
        onStage(id, "failed", Option(error.getMessage).getOrElse(error.toString))
        throw error

  private def patchRequest(task: TaskSpec, run: LocalizationRun, context: Vector[(String, String)]): JsonNode =
    val req = mapper.createObjectNode()
    req.put("schema_version", "1.0"); req.put("task_id", task.taskId); req.put("task_type", "patch_generation"); req.put("agent", "developer")
    req.put("mission", "Repair the reported defect with a minimal unified diff limited to the WorkOrder allowed paths. Do not run tools or include prose outside the JSON response.")
    val input = req.putObject("input")
    input.putObject("issue").put("description", task.problem)
    val order = input.putObject("work_order"); order.put("work_order_id", run.workOrder.id)
    val allowed = order.putArray("allowed_paths"); run.workOrder.allowedPaths.foreach(allowed.add)
    val candidates = input.putObject("localization_report").putArray("candidates")
    run.report.candidates.foreach { c =>
      val item = candidates.addObject(); item.put("path", c.path); c.symbol.fold(item.putNull("symbol"))(item.put("symbol", _)); item.put("reason", c.reason)
    }
    val code = input.putArray("code_context")
    context.foreach { case (path, content) => val item = code.addObject(); item.put("path", path); item.put("content", content) }
    val constraints = req.putArray("constraints")
    constraints.add("Return a valid unified diff with a/ and b/ paths.")
    constraints.add("Include exact unchanged context after each changed block, keep hunk counts accurate, and end the unified diff with a newline.")
    constraints.add("Change only WorkOrder.allowed_paths; do not include shell commands.")
    constraints.add("Preserve unrelated behavior and explain the root cause and regression test rationale.")
    constraints.add("Ground the root cause and proposed change in the supplied issue and code context. Give a concise evidence summary, clearly label uncertainty, and do not provide hidden chain-of-thought.")
    constraints.add("Write root_cause_hypothesis, regression_test_rationale, and uncertainty in Korean. Keep the unified diff valid in the source language and do not translate identifiers or code.")
    constraints.add("Before returning the diff, review the syntax of every changed Python file: match parentheses, brackets, and braces; include commas between tuple, list, and dictionary entries; preserve valid indentation; and ensure the complete file remains valid Python. Do not claim to have executed Python checks.")
    constraints.add("If input.patch_validation_feedback is present, correct the previous diff using the exact supplied source context and validation error.")
    req

  private def validatePythonSyntax(repository: Path, paths: Vector[String]): Unit =
    paths.filter(_.endsWith(".py")).filter(path => Files.isRegularFile(safePath(repository, path))).foreach { path =>
      process(Vector("python3", "-c", "import ast,pathlib,sys; ast.parse(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'))", safePath(repository, path).toString), repository, Duration.ofMinutes(2))
    }

  private def callForPatch(llm: ChatModel, request: JsonNode, taskId: String, workspaceRoot: Path, manual: Option[Path], onLlmArtifact: LlmArtifact => Unit, attempt: Int = 1): JsonNode =
    val packetPath = workspaceRoot.resolve(taskId).resolve("manual-llm/localization_request.json")
    val prompt = s"""Perform the `patch.propose` task. Follow the request constraints and return exactly one JSON object matching the supplied schema. Do not add Markdown or commentary.
                  |REQUEST JSON
                  |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(request)}
                  |RESPONSE JSON SCHEMA
                  |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(schema)}""".stripMargin
    val manualForStep = if attempt > 1 then None else manual.filter { responsePath =>
      Files.isRegularFile(responsePath) && Files.isRegularFile(packetPath) &&
        mapper.readTree(Files.readString(packetPath)).path("step_id").asText("") == "patch.propose"
    }
    manualForStep match
      case Some(responsePath) =>
        val response = mapper.readTree(Files.readString(responsePath))
        savePatchArtifacts(taskId, workspaceRoot, request, prompt, response, onLlmArtifact, attempt)
        response
      case None =>
        try
          val response = llm.complete(request, Some(schema))
          savePatchArtifacts(taskId, workspaceRoot, request, prompt, response, onLlmArtifact, attempt)
          response
        catch
          case error: Exception =>
            Files.createDirectories(packetPath.getParent)
            val packet = mapper.createObjectNode(); packet.put("step_id", "patch.propose")
            packet.set[JsonNode]("request", request); packet.set[JsonNode]("response_schema", schema)
            packet.put("prompt", prompt)
            Files.writeString(packetPath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(packet))
            val promptPath = packetPath.resolveSibling(s"patch_propose${if attempt == 1 then "" else s"_attempt_$attempt"}_prompt.txt")
            Files.writeString(promptPath, prompt)
            val failure = mapper.createObjectNode(); failure.put("event_type", "llm_task_failed"); failure.put("step_id", "patch.propose")
            failure.put("attempt", attempt); failure.put("request_artifact", packetPath.toString); failure.put("error", Option(error.getMessage).getOrElse(error.toString))
            val knowledgePath = TaskKnowledgeLog.append(workspaceRoot, taskId, failure)
            onLlmArtifact(LlmArtifact("patch.propose", promptPath, None, Some(knowledgePath)))
            throw RuntimeException(s"Local LLM failed at patch.propose: ${Option(error.getMessage).getOrElse(error.toString)}. Prompt and schema are available in the browser. Request: $packetPath", error)

  private def savePatchArtifacts(taskId: String, workspaceRoot: Path, request: JsonNode, prompt: String, response: JsonNode, onLlmArtifact: LlmArtifact => Unit, attempt: Int): Unit =
    val directory = workspaceRoot.resolve(taskId).resolve("llm-artifacts")
    Files.createDirectories(directory)
    val prefix = if attempt == 1 then "patch_propose" else s"patch_propose_attempt_$attempt"
    val promptPath = directory.resolve(s"${prefix}_prompt.txt")
    val requestPath = directory.resolve(s"${prefix}_request.json")
    val responsePath = directory.resolve(s"${prefix}_response.json")
    Files.writeString(promptPath, prompt)
    Files.writeString(requestPath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(request))
    Files.writeString(responsePath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(response))
    val knowledgePath = TaskKnowledgeLog.append(workspaceRoot, taskId,
      TaskKnowledgeLog.llmTask("patch.propose", attempt, promptPath, requestPath, responsePath, response))
    onLlmArtifact(LlmArtifact("patch.propose", promptPath, Some(responsePath), Some(knowledgePath)))

  private def runSweBench(taskId: String, dataset: String, patch: String, workspaceRoot: Path): TestResult =
    val taskRepo = sys.env.get("APF_AJD_SWEBENCH_TASK_REPO").map(Path.of(_)).filter(Files.isDirectory(_))
    if taskRepo.isEmpty then return TestResult("blocked", None, "Docker SWE-bench task repository is not configured. Set APF_AJD_SWEBENCH_TASK_REPO.")
    val cli = sys.env.get("APF_AJD_SWEBENCH_CLI").orElse(sys.env.get("PATH").toVector.flatMap(_.split(java.io.File.pathSeparator)).map(Path.of(_).resolve("swebench")).find(Files.isExecutable(_)).map(_.toString))
    if cli.isEmpty then return TestResult("blocked", None, "SWE-bench CLI is missing. Install swebench>=5 and set APF_AJD_SWEBENCH_CLI if needed.")
    val runId = s"dr-scala-${taskId}-${System.currentTimeMillis()}"
    val evalDir = workspaceRoot.toAbsolutePath.normalize().resolve(taskId).resolve("swebench_eval")
    Files.createDirectories(evalDir)
    val predictions = evalDir.resolve("predictions.jsonl")
    val row = mapper.createObjectNode(); row.put("instance_id", taskId); row.put("model_name_or_path", "dr-apf-scala"); row.put("model_patch", patch)
    Files.writeString(predictions, mapper.writeValueAsString(row) + "\n", StandardCharsets.UTF_8)
    val stdout = evalDir.resolve("harness.stdout.log"); val stderr = evalDir.resolve("harness.stderr.log")
    val command = Vector(cli.get, "eval", dataset, "--predictions", predictions.toAbsolutePath.normalize().toString, "--instance", taskId, "--workers", "1", "--timeout", "1800", "--task-repo", taskRepo.get.toAbsolutePath.toString, "--run-id", runId)
    val proc = new ProcessBuilder(command*).directory(evalDir.toFile).redirectOutput(stdout.toFile).redirectError(stderr.toFile).start()
    try
      val completed = proc.waitFor(sys.env.getOrElse("APF_AJD_SWEBENCH_TIMEOUT_SECONDS", "7200").toLong, TimeUnit.SECONDS)
      if !completed then
        proc.destroyForcibly()
        proc.waitFor(30, TimeUnit.SECONDS)
        return TestResult("blocked", None, s"SWE-bench evaluation exceeded timeout; logs: $stdout and $stderr")
      if proc.exitValue() != 0 then
        val detail = if Files.exists(stderr) then Files.readString(stderr).takeRight(2000) else ""
        return TestResult("blocked", None, s"SWE-bench exited with ${proc.exitValue()}: $detail")
      val reports = Files.walk(evalDir)
      try
        val resolved = reports.iterator().asScala.filter(p => p.toString.endsWith(".json")).flatMap { path =>
          try
            val node = mapper.readTree(Files.readString(path))
            val task = if node.has(taskId) then node.path(taskId) else node
            if task.has("resolved") then Some(task.path("resolved").asBoolean()) else None
          catch case _: Exception => None
        }.take(1).toVector.headOption
        resolved match
          case Some(true) => TestResult("passed", Some(true), "SWE-bench Docker tests confirmed the repair.")
          case Some(false) => TestResult("failed", Some(false), "SWE-bench Docker tests did not confirm the repair.")
          case None => TestResult("blocked", None, s"Harness completed but no resolved report was found. Logs: $stdout and $stderr")
      finally reports.close()
    finally cleanupSweBenchResources(cli.get, runId, taskId, taskRepo.get, workspaceRoot, evalDir)

  private def cleanupSweBenchResources(cli: String, runId: String, taskId: String, taskRepo: Path, workspaceRoot: Path, evalDir: Path): Unit =
    val log = evalDir.resolve("resource-cleanup.log")
    def record(eventType: String, message: String): Unit =
      try
        val event = mapper.createObjectNode(); event.put("event_type", eventType); event.put("step_id", "swebench.evaluate"); event.put("detail", message)
        TaskKnowledgeLog.append(workspaceRoot, taskId, event)
      catch case _: Exception => ()
    try
      val cleanup = new ProcessBuilder(cli, "images", "clean", "--run-id", runId)
        .directory(evalDir.toFile).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile)).start()
      if !cleanup.waitFor(60, TimeUnit.SECONDS) then
        cleanup.destroyForcibly()
        record("docker_container_cleanup_failed", s"SWE-bench run container cleanup timed out; log: $log")
      else if cleanup.exitValue() != 0 then
        record("docker_container_cleanup_failed", s"SWE-bench run container cleanup exited ${cleanup.exitValue()}; log: $log")
      else record("docker_container_cleanup", s"Run-scoped evaluation containers cleaned; log: $log")
    catch case error: Exception => record("docker_container_cleanup_failed", Option(error.getMessage).getOrElse(error.toString))

    if !sys.env.getOrElse("DR_APF_SWEBENCH_KEEP_IMAGES", "false").equalsIgnoreCase("true") then
      try
        val root = taskRepo.toRealPath()
        val yaml = root.resolve("tasks").resolve(taskId).resolve("task.yaml").normalize()
        require(yaml.startsWith(root) && Files.isRegularFile(yaml) && yaml.toRealPath().startsWith(root), s"Task metadata is missing or outside task repository: $yaml")
        val imagePattern = "(?m)^\\s*image:\\s*['\\\"]?([^\\s'\\\"]+)".r
        val image = imagePattern.findFirstMatchIn(Files.readString(yaml, StandardCharsets.UTF_8)).map(_.group(1))
          .filter(_.matches("[A-Za-z0-9._/:@-]+"))
          .getOrElse(throw IllegalArgumentException(s"Could not safely identify the SWE-bench image for $taskId"))
        val removal = new ProcessBuilder("docker", "image", "rm", image)
          .directory(evalDir.toFile).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile)).start()
        if removal.waitFor(60, TimeUnit.SECONDS) && removal.exitValue() == 0 then
          record("docker_image_cleaned", s"Removed only the task image $image; shared Docker layers remain reusable.")
        else
          removal.destroyForcibly()
          record("docker_image_cleanup_failed", s"Could not remove task image $image; details: $log")
      catch case error: Exception => record("docker_image_cleanup_failed", Option(error.getMessage).getOrElse(error.toString))
    else record("docker_image_retained", "DR_APF_SWEBENCH_KEEP_IMAGES=true; task image retained for faster re-evaluation.")

  private def prepareDeveloperWorkspace(base: Path, task: TaskSpec, workspaceRoot: Path): Path =
    // Git resolves a relative worktree destination from its working directory (the base
    // checkout), which can accidentally nest developer/ inside base/. Always pass absolutes.
    val baseAbsolute = base.toAbsolutePath.normalize()
    val destination = WorkspaceCleanup.developerPath(workspaceRoot, WorkspaceCleanup.TaskWorkspace(task.taskId, task.repository, task.baseCommit))
    Files.createDirectories(destination.getParent)
    // A prior interrupted run can leave a registered worktree whose directory is gone.
    // Prune those records before trying to add the same deterministic path again.
    git(baseAbsolute, Vector("worktree", "prune", "--expire", "now"))
    if !Files.exists(destination, LinkOption.NOFOLLOW_LINKS) then
      git(baseAbsolute, Vector("worktree", "add", "--detach", destination.toString, task.baseCommit))
    else if Files.isDirectory(destination, LinkOption.NOFOLLOW_LINKS) && Files.exists(destination.resolve(".git"), LinkOption.NOFOLLOW_LINKS) then
      git(destination, Vector("reset", "--hard", task.baseCommit))
      git(destination, Vector("clean", "-fdx"))
    else
      throw IllegalStateException(s"Developer workspace path exists but is not a Git worktree: $destination")
    destination

  private def changedPaths(diff: String): Vector[String] =
    val oldPaths = "(?m)^--- a/(.+)$".r.findAllMatchIn(diff).map(_.group(1))
    val newPaths = "(?m)^\\+\\+\\+ b/(.+)$".r.findAllMatchIn(diff).map(_.group(1))
    (oldPaths ++ newPaths).filterNot(_ == "/dev/null").toVector.distinct

  /** Correct stale hunk ranges/counts using exact context from the checked-out source. */
  private def normalizeUnifiedDiff(diff: String, repository: Path): String =
    val hasFinalNewline = diff.endsWith("\n")
    val allLines = diff.split("\n", -1).toVector
    val lines = if hasFinalNewline then allLines.dropRight(1) else allLines
    val output = Vector.newBuilder[String]
    var filePath: Option[String] = None
    var originalLines = Vector.empty[String]
    var precedingDelta = 0
    var index = 0
    val Hunk = raw"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(.*)".r

    while index < lines.size do
      lines(index) match
        case oldHeader if oldHeader.startsWith("--- a/") || oldHeader == "--- /dev/null" =>
          filePath = if oldHeader == "--- /dev/null" then None else Some(oldHeader.stripPrefix("--- a/"))
          originalLines = filePath.map(path =>
            val source = safePath(repository, path)
            if Files.isRegularFile(source) then Files.readAllLines(source, StandardCharsets.UTF_8).asScala.toVector else Vector.empty
          ).getOrElse(Vector.empty)
          precedingDelta = 0
          output += lines(index)
          index += 1
        case Hunk(oldStartText, _, newStartText, _, suffix) =>
          val bodyStart = index + 1
          var bodyEnd = bodyStart
          while bodyEnd < lines.size &&
              !lines(bodyEnd).startsWith("@@ ") &&
              !lines(bodyEnd).startsWith("--- a/") &&
              lines(bodyEnd) != "--- /dev/null" &&
              !lines(bodyEnd).startsWith("diff --git ") do
            bodyEnd += 1
          val body = lines.slice(bodyStart, bodyEnd)
          val oldBlock = body.collect {
            case line if line.startsWith(" ") || line.startsWith("-") => line.drop(1)
          }
          val contextLineCount = body.count(_.startsWith(" "))
          var newCount = body.count(line => line.startsWith(" ") || line.startsWith("+"))
          var correctedBody = body
          var correctedOldCount = oldBlock.size
          var correctedNewStart: Option[Int] = None
          var insertionOldStart: Option[Int] = None
          var oldStart: Int =
            if oldBlock.isEmpty then oldStartText.toInt
            else
              val candidates = originalLines.indices.flatMap { start =>
                if start + oldBlock.size > originalLines.size then None
                else
                  val sourceBlock = originalLines.slice(start, start + oldBlock.size)
                  var oldOffset = 0
                  val deletedMatch = body.forall { line =>
                    if line.startsWith("+") then true
                    else if line.startsWith(" ") || line.startsWith("-") then
                      val matches = !line.startsWith("-") || sourceBlock(oldOffset) == line.drop(1)
                      oldOffset += 1
                      matches
                    else true
                  }
                  if !deletedMatch then None
                  else
                    var contextOffset = 0
                    val exactContext = body.count { line =>
                      if line.startsWith("+") then false
                      else if line.startsWith(" ") || line.startsWith("-") then
                        val matches = line.startsWith(" ") && sourceBlock(contextOffset) == line.drop(1)
                        contextOffset += 1
                        matches
                      else false
                    }
                    Some((start, exactContext))
              }
              val requested = oldStartText.toInt - 1
              val minimumExactContext = if contextLineCount <= 2 then contextLineCount else math.ceil(contextLineCount * 0.8).toInt
              val viable = candidates.filter(_._2 >= minimumExactContext)
              val bestScore = viable.map(_._2).maxOption
              val best = bestScore.map(score => viable.filter(_._2 == score).map(_._1)).getOrElse(Vector.empty)
              val selected =
                if best.size == 1 then Some(best.head)
                else if best.contains(requested) then Some(requested)
                else None
              if selected.nonEmpty then
                val sourceStart = selected.get
                var oldOffset = 0
                correctedBody = body.map { line =>
                  if line.startsWith(" ") then
                    val corrected = " " + originalLines(sourceStart + oldOffset)
                    oldOffset += 1
                    corrected
                  else if line.startsWith("-") then
                    oldOffset += 1
                    line
                  else line
                }
                // Keep a real source line after the changed block so Git can
                // anchor minimal model hunks that otherwise end at an addition.
                val followingSourceLine = sourceStart + oldBlock.size
                if !correctedBody.lastOption.exists(_.startsWith(" ")) && followingSourceLine < originalLines.size then
                  correctedBody = correctedBody :+ (" " + originalLines(followingSourceLine))
                  correctedOldCount += 1
                  newCount += 1
                sourceStart + 1
              else if body.exists(_.startsWith("+")) && !body.exists(_.startsWith("-")) then
                val addedLines = body.filter(_.startsWith("+"))
                val firstAddition = body.indexWhere(_.startsWith("+"))
                val lastAddition = body.lastIndexWhere(_.startsWith("+"))
                val oneAdditionBlock = body.slice(firstAddition, lastAddition + 1).forall(_.startsWith("+"))
                val followingAnchors = body.drop(lastAddition + 1).filter(_.startsWith(" ")).flatMap { line =>
                  val matches = originalLines.indices.filter(index => originalLines(index) == line.drop(1))
                  if matches.size == 1 then Some(matches.head) else None
                }
                val precedingAnchors = body.take(firstAddition).filter(_.startsWith(" ")).flatMap { line =>
                  val matches = originalLines.indices.filter(index => originalLines(index) == line.drop(1))
                  if matches.size == 1 then Some(matches.head) else None
                }
                val insertionAnchor = followingAnchors.headOption.filter { anchor =>
                  precedingAnchors.forall(_ < anchor)
                }
                if oneAdditionBlock && insertionAnchor.nonEmpty then
                  val anchor = insertionAnchor.get
                  correctedBody = addedLines :+ (" " + originalLines(anchor))
                  correctedOldCount = 1
                  newCount = addedLines.size + 1
                  insertionOldStart = Some(anchor + 1)
                  correctedNewStart = Some(anchor + 1 + precedingDelta)
                  anchor
                else
                  val excerptStart = math.max(0, math.max(0, requested) - 3)
                  val excerptEnd = math.min(originalLines.size, math.max(excerptStart + 10, math.max(0, requested) + oldBlock.size + 3))
                  val expected = oldBlock.take(16).map(_.take(180)).mkString("\n")
                  val actual = originalLines.slice(excerptStart, excerptEnd).zipWithIndex.map { case (line, offset) => f"${excerptStart + offset + 1}%5d: ${line.take(180)}" }.mkString("\n")
                  throw IllegalArgumentException(
                    s"Patch hunk context did not match ${filePath.getOrElse("source file")} near line ${requested + 1}; matching source contexts: ${candidates.size}; exact context lines: ${bestScore.getOrElse(0)}/$contextLineCount. Expected context:\n$expected\nActual source excerpt:\n$actual"
                  )
              else
                val excerptStart = math.max(0, math.max(0, requested) - 3)
                val excerptEnd = math.min(originalLines.size, math.max(excerptStart + 10, math.max(0, requested) + oldBlock.size + 3))
                val expected = oldBlock.take(16).map(_.take(180)).mkString("\n")
                val actual = originalLines.slice(excerptStart, excerptEnd).zipWithIndex.map { case (line, offset) => f"${excerptStart + offset + 1}%5d: ${line.take(180)}" }.mkString("\n")
                throw IllegalArgumentException(
                  s"Patch hunk context did not match ${filePath.getOrElse("source file")} near line ${requested + 1}; matching source contexts: ${candidates.size}; exact context lines: ${bestScore.getOrElse(0)}/$contextLineCount. Expected context:\n$expected\nActual source excerpt:\n$actual"
                )
          val oldCount = correctedOldCount
          val normalizedOldStart = insertionOldStart.getOrElse(oldStart)
          val newStart = correctedNewStart.getOrElse((if oldBlock.isEmpty then newStartText.toInt else normalizedOldStart) + precedingDelta)
          output += s"@@ -$normalizedOldStart,$correctedOldCount +$newStart,$newCount @@$suffix"
          // Whitespace-only added lines are semantically blank. Canonicalize them
          // so model-generated indentation on empty lines cannot fail diff --check.
          output ++= correctedBody.map { line =>
            if line.startsWith("+") && line.drop(1).trim.isEmpty then "+" else line
          }
          precedingDelta += newCount - oldCount
          index = bodyEnd
        case line =>
          output += line
          index += 1
    // Unified diffs are line-oriented; always terminate the final patch line even
    // when the model omitted the trailing newline in its JSON string.
    output.result().mkString("\n") + "\n"

  private def safePath(root: Path, relative: String): Path =
    val rel = Path.of(relative)
    require(!rel.isAbsolute && !rel.iterator().asScala.exists(_.toString == ".."), "Patch path traversal rejected")
    val base = root.toRealPath()
    val target = base.resolve(rel).normalize()
    require(target.startsWith(base), "Patch path escapes repository")
    target

  private def git(cwd: Path, args: Vector[String]): String = process(Vector("git") ++ args, cwd, Duration.ofMinutes(2))

  private def process(command: Vector[String], cwd: Path, timeout: Duration): String =
    val process = new ProcessBuilder(command*).directory(cwd.toFile).redirectErrorStream(true).start()
    val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    if !process.waitFor(timeout.toMillis, TimeUnit.MILLISECONDS) then
      process.destroyForcibly(); throw RuntimeException(s"Command timed out: ${command.head}")
    if process.exitValue() != 0 then throw RuntimeException(s"Command failed (${command.head}): ${output.takeRight(2000)}")
    output
