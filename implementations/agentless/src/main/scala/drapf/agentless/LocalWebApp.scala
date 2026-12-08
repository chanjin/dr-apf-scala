package drapf.agentless

import RuntimePorts.*
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.json.JsonMapper
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, Executors}
import scala.jdk.CollectionConverters.*

/** Local browser UI for one-task localization runs and manual LLM recovery. */
final class LocalWebApp(port: Int, cacheRoot: Path, workspaceRoot: Path, tasksFile: Path):
  private case class DatasetTask(taskId: String, repository: String, baseCommit: String, problem: String, dataset: String)
  private case class StageProgress(id: String, label: String, kind: String, description: String, status: String, detail: String = "", durationMs: Long = 0L)
  private case class RunRecord(
      id: String,
      task: TaskSpec,
      @volatile var status: String,
      @volatile var message: String,
      @volatile var result: Option[LocalizationRun] = None,
      @volatile var repair: Option[RepairPipeline.RepairResult] = None,
      @volatile var manualPacket: Option[Path] = None,
      @volatile var manualPrompt: Option[String] = None,
      @volatile var llmArtifacts: Vector[LlmArtifact] = Vector.empty,
      @volatile var manualResponse: Option[Path] = None,
      @volatile var progress: Vector[StageProgress] = LocalWebApp.workflowStages.map { case (id, label, kind, description) => StageProgress(id, label, kind, description, "pending") },
      @volatile var failedStep: Option[String] = None,
      @volatile var stageStartedNanos: Map[String, Long] = Map.empty,
      @volatile var startedAt: Long = 0L,
      @volatile var finishedAt: Long = 0L,
      @volatile var batchId: Option[String] = None,
      @volatile var workspaceCleaned: Boolean = false
  )
  private case class BatchRecord(
      id: String,
      taskIds: Vector[String],
      startedAt: Long,
      mode: String = "all",
      populationSize: Int,
      @volatile var stopRequested: Boolean = false,
      @volatile var finishedAt: Long = 0L
  )

  private val runs = new ConcurrentHashMap[String, RunRecord]()
  private val batches = new ConcurrentHashMap[String, BatchRecord]()
  private val mapper = JsonMapper.builder().build()
  private val datasetTasks: Vector[DatasetTask] = loadTasks()
  restoreRuns()
  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0)
  private val executor = Executors.newCachedThreadPool()
  private val batchExecutor = Executors.newSingleThreadExecutor()
  private val batchAdmissionLock = new Object()
  server.setExecutor(executor)
  server.createContext("/", handle)
  resumeIncompleteBatches()

  def start(): Unit =
    server.start()
    println(s"Defect repair UI: http://127.0.0.1:${server.getAddress.getPort}")

  private def handle(exchange: HttpExchange): Unit =
    try
      val path = exchange.getRequestURI.getPath
      (exchange.getRequestMethod, path) match
        case ("GET", "/") => html(exchange, indexPage())
        case ("GET", "/api/tasks") =>
          val body = mapper.createArrayNode()
          datasetTasks.foreach { task =>
            val item = body.addObject(); item.put("task_id", task.taskId); item.put("repository", task.repository); item.put("base_commit", task.baseCommit)
          }
          send(exchange, 200, mapper.writeValueAsString(body), "application/json; charset=utf-8")
        case ("GET", p) if p.startsWith("/api/tasks/") =>
          val id = java.net.URLDecoder.decode(p.stripPrefix("/api/tasks/"), StandardCharsets.UTF_8)
          datasetTasks.find(_.taskId == id).fold(send(exchange, 404, "Task not found")) { task =>
            val body = mapper.createObjectNode(); body.put("task_id", task.taskId); body.put("repository", task.repository); body.put("base_commit", task.baseCommit); body.put("problem", task.problem)
            send(exchange, 200, mapper.writeValueAsString(body), "application/json; charset=utf-8")
          }
        case ("POST", "/runs") => createRun(exchange)
        case ("POST", "/batches") => createBatch(exchange)
        case ("GET", p) if p.matches("/runs/[^/]+/knowledge") => serveTaskKnowledge(exchange, p)
        case ("GET", p) if p.matches("/runs/[^/]+/knowledge\\.jsonl") => serveRawTaskKnowledge(exchange, p)
        case ("GET", p) if p.matches("/batches/[^/]+") =>
          val id = p.stripPrefix("/batches/")
          Option(batches.get(id)).fold(send(exchange, 404, "Batch not found"))(batch => html(exchange, batchPage(batch)))
        case ("GET", p) if p.matches("/batches/[^/]+/cleanup-preview") =>
          val id = p.stripPrefix("/batches/").stripSuffix("/cleanup-preview")
          Option(batches.get(id)).fold(send(exchange, 404, "Batch not found"))(batch => send(exchange, 200, mapper.writeValueAsString(cleanupPreview(batch)), "application/json; charset=utf-8"))
        case ("POST", p) if p.matches("/batches/[^/]+/stop") =>
          val id = p.stripPrefix("/batches/").stripSuffix("/stop")
          Option(batches.get(id)).fold(send(exchange, 404, "Batch not found"))(batch => stopBatch(exchange, batch))
        case ("POST", p) if p.matches("/batches/[^/]+/cleanup") =>
          val id = p.stripPrefix("/batches/").stripSuffix("/cleanup")
          Option(batches.get(id)).fold(send(exchange, 404, "Batch not found"))(batch => cleanupBatch(exchange, batch))
        case ("GET", p) if p.matches("/runs/[^/]+/llm/[^/]+/(prompt|response|knowledge)") => serveLlmArtifact(exchange, p)
        case ("GET", p) if p.startsWith("/runs/") =>
          val id = p.stripPrefix("/runs/")
          Option(runs.get(id)).fold(send(exchange, 404, "Run not found"))(run => html(exchange, runPage(run)))
        case ("POST", p) if p.startsWith("/runs/") && p.endsWith("/manual") =>
          val id = p.stripPrefix("/runs/").stripSuffix("/manual").stripSuffix("/")
          Option(runs.get(id)).fold(send(exchange, 404, "Run not found"))(run => resumeManual(exchange, run))
        case ("POST", p) if p.startsWith("/runs/") && p.endsWith("/resume") =>
          val id = p.stripPrefix("/runs/").stripSuffix("/resume").stripSuffix("/")
          Option(runs.get(id)).fold(send(exchange, 404, "Run not found"))(run => resumeCheckpoint(exchange, run))
        case _ => send(exchange, 404, "Not found")
    catch
      case error: Throwable =>
        val body = mapper.createObjectNode()
        body.put("error", Option(error.getMessage).getOrElse(error.toString))
        send(exchange, 500, mapper.writeValueAsString(body), "application/json; charset=utf-8")
    finally exchange.close()

  private def createRun(exchange: HttpExchange): Unit =
    val json = mapper.readTree(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
    val selected = datasetTasks.find(_.taskId == json.path("task_id").asText(""))
      .getOrElse(throw IllegalArgumentException("test.jsonl에서 태스크를 선택하세요."))
    val task = TaskSpec(selected.taskId, selected.repository, selected.baseCommit, selected.problem, selected.dataset)
    val id = UUID.randomUUID().toString
    val record = RunRecord(id, task, "queued", "요청을 접수했습니다.")
    record.startedAt = System.currentTimeMillis()
    runs.put(id, record)
    persistRun(record)
    executor.submit(new Runnable { def run(): Unit = LocalWebApp.this.execute(record, None) })
    val response = mapper.createObjectNode()
    response.put("run_id", id)
    response.put("status", "queued")
    send(exchange, 202, mapper.writeValueAsString(response), "application/json; charset=utf-8")

  private def resumeManual(exchange: HttpExchange, record: RunRecord): Unit =
    require(record.status == "failed", "실패한 실행만 수동 응답으로 재개할 수 있습니다.")
    val body = mapper.readTree(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
    val response = body.path("response").asText("").trim
    require(response.nonEmpty, "LLM 응답 JSON을 입력하세요.")
    val destination = record.manualPacket.map(_.resolveSibling("localization_response.json")).getOrElse(
      workspaceRoot.resolve(record.task.taskId).resolve("manual-llm/localization_response.json")
    )
    Files.createDirectories(destination.getParent)
    mapper.readTree(response) // reject invalid JSON before persisting
    Files.writeString(destination, response, StandardCharsets.UTF_8)
    record.manualResponse = Some(destination)
    record.status = "queued"
    record.message = "수동 응답을 저장했습니다. 재개 중입니다."
    record.finishedAt = 0L
    record.batchId.flatMap(id => Option(batches.get(id))).foreach { batch => batch.finishedAt = 0L; persistBatch(batch) }
    persistRun(record)
    executor.submit(new Runnable { def run(): Unit = LocalWebApp.this.execute(record, Some(destination)) })
    send(exchange, 202, "{\"status\":\"queued\"}", "application/json; charset=utf-8")

  private def resumeCheckpoint(exchange: HttpExchange, record: RunRecord): Unit =
    val resumeTestOnly = canResumeSwebench(record)
    require(
      (record.status == "failed" && record.manualPacket.isEmpty) || (record.status == "blocked" && resumeTestOnly),
      "LLM 실패는 프롬프트에 응답한 뒤 재개하세요. SWE-bench 차단은 저장된 패치가 있을 때 테스트만 재개할 수 있습니다."
    )
    record.status = "queued"
    record.message = if resumeTestOnly then "저장된 패치와 정적 검사 결과를 사용해 격리 테스트만 재개합니다." else "저장된 체크포인트에서 재개합니다."
    record.finishedAt = 0L
    record.batchId.flatMap(id => Option(batches.get(id))).foreach { batch => batch.finishedAt = 0L; persistBatch(batch) }
    persistRun(record)
    val cacheOnly = runDirectory(record).resolve("resume-cache-only.json")
    executor.submit(new Runnable { def run(): Unit = LocalWebApp.this.execute(record, Some(cacheOnly)) })
    send(exchange, 202, "{\"status\":\"queued\"}", "application/json; charset=utf-8")

  private def execute(run: RunRecord, manual: Option[Path]): Unit =
    val rehydrateWorkspace = run.workspaceCleaned
    run.workspaceCleaned = false
    run.repair = None
    run.status = "running"
    val resumeTestOnly = canResumeSwebench(run)
    run.message = if resumeTestOnly then "저장된 패치로 SWE-bench 격리 테스트를 다시 실행하고 있습니다." else "저장소 조사와 위치 찾기를 실행하고 있습니다."
    val progress = (id: String, status: String, detail: String) => updateProgress(run, id, status, detail)
    val llmArtifact: LlmArtifact => Unit = artifact => run.synchronized {
      run.llmArtifacts = (run.llmArtifacts.filterNot(_.stepId == artifact.stepId) :+ artifact)
    }
    try
      if resumeTestOnly then
        run.repair = Some(RepairPipeline.resumeEvaluation(run.task, cacheRoot, workspaceRoot, onStage = progress))
      else
        executeFromLocalization(run, manual, progress, llmArtifact, forceRelocalize = rehydrateWorkspace)
      run.status = run.repair.get.finalStatus
      run.message = run.repair.get.testResult.detail
      if run.status == "rejected" then run.failedStep = Some("swebench.evaluate")
      run.finishedAt = System.currentTimeMillis()
    catch
      case error: Throwable =>
        run.status = "failed"
        run.message = Option(error.getMessage).getOrElse(error.toString)
        if run.failedStep.isEmpty then
          val active = run.progress.find(_.status == "running").map(_.id).getOrElse("workflow.startup")
          updateProgress(run, active, "failed", run.message)
        run.failedStep = run.progress.find(_.status == "failed").map(_.id).orElse(run.failedStep)
        val packet = workspaceRoot.resolve(run.task.taskId).resolve("manual-llm/localization_request.json")
        if Files.isRegularFile(packet) && manualPacketMatchesFailure(packet, run.failedStep.getOrElse("")) then
          try
            val packetNode = mapper.readTree(Files.readString(packet))
            run.manualPacket = Some(packet)
            run.manualPrompt = Option(packetNode.path("prompt").asText(null))
          catch case _: Exception => ()
        try
          val event = mapper.createObjectNode(); event.put("event_type", "workflow_failure")
          event.put("failed_step", run.failedStep.getOrElse("workflow.startup")); event.put("error", run.message)
          val category = FailureDiagnostics.classify(run.status, run.failedStep.getOrElse("workflow.startup"), run.message)
          event.put("failure_category", category.code); event.put("failure_category_label", category.label)
          TaskKnowledgeLog.append(workspaceRoot, run.task.taskId, event)
        catch case _: Exception => ()
        run.finishedAt = System.currentTimeMillis()
    persistRun(run)
    cleanupTerminalWorkspace(run)
    refreshBatchStatus(run)

  private def executeFromLocalization(
      run: RunRecord,
      manual: Option[Path],
      progress: (String, String, String) => Unit,
      llmArtifact: LlmArtifact => Unit,
      forceRelocalize: Boolean = false
  ): Unit =
      progress("workflow.startup", "running", "실행기와 로컬 모델 클라이언트를 준비합니다.")
      val ollama = new OllamaClient()
      val runner = new LocalizationRunner(new GitRepositoryAdapter(), ollama, ollama, cacheRoot, workspaceRoot, onStage = progress, onLlmArtifact = llmArtifact)
      progress("workflow.startup", "completed", "준비 완료")
      val cached = if forceRelocalize then None else run.result.orElse(loadLocalization(run))
      run.result = Some(cached.getOrElse(runner.run(run.task, manual)))
      saveLocalization(run, run.result.get)
      run.message = "패치 생성과 격리 테스트를 실행하고 있습니다."
      run.repair = Some(RepairPipeline.run(run.result.get, ollama, workspaceRoot, run.task.dataset, manual, progress, onLlmArtifact = llmArtifact))

  private def cleanupTerminalWorkspace(run: RunRecord): Unit =
    try cleanupTerminalWorkspaceUnsafe(run)
    catch case error: Exception =>
      try
        val event = mapper.createObjectNode(); event.put("event_type", "workspace_cleanup_failed")
        event.put("error", Option(error.getMessage).getOrElse(error.toString))
        TaskKnowledgeLog.append(workspaceRoot, run.task.taskId, event)
      catch case _: Exception => ()

  private def cleanupTerminalWorkspaceUnsafe(run: RunRecord): Unit =
    val blockedAtEvaluation = run.status == "blocked" && run.failedStep.contains("swebench.evaluate")
    val hasTestResumeCheckpoint = RepairPipeline.canResumeEvaluation(run.task, workspaceRoot) ||
      RepairPipeline.restoreLegacyCheckpoint(run.task, workspaceRoot, run.progress.exists(s => s.id == "patch.static_verify" && s.status == "completed"))
    if blockedAtEvaluation && !hasTestResumeCheckpoint then return
    val anotherRunActive = runs.values().asScala.exists(other =>
      other.id != run.id && other.task.taskId == run.task.taskId && Set("queued", "running", "blocked")(other.status)
    )
    if anotherRunActive then return
    val task = WorkspaceCleanup.TaskWorkspace(run.task.taskId, run.task.repository, run.task.baseCommit)
    // Persist intent before removing anything so a crash during cleanup will force a safe rehydrate on resume.
    run.workspaceCleaned = true
    persistRun(run)
    val result = WorkspaceCleanup.clean(cacheRoot, workspaceRoot, Vector(task), estimateBytes = false)
    if result.removed.isEmpty then run.workspaceCleaned = false
    persistRun(run)
    if result.removed.nonEmpty && result.failures.isEmpty && result.skipped.isEmpty then
      try
        val event = mapper.createObjectNode(); event.put("event_type", "workspace_cleaned"); event.put("removed_worktree_count", result.removed.size)
        event.put("retained_artifacts", "patch, LLM prompts/responses, task knowledge, SWE-bench reports/logs and shared repository cache")
        TaskKnowledgeLog.append(workspaceRoot, run.task.taskId, event)
      catch case _: Exception => ()
    else if result.failures.nonEmpty || result.skipped.nonEmpty then
      try
        val event = mapper.createObjectNode(); event.put("event_type", "workspace_cleanup_failed")
        result.failures.foreach { case (candidate, reason) =>
          val item = event.withArray("failures").addObject(); item.put("path", candidate.path.toString); item.put("reason", reason)
        }
        result.skipped.foreach(reason => event.withArray("skipped").add(reason))
        TaskKnowledgeLog.append(workspaceRoot, run.task.taskId, event)
      catch case _: Exception => ()

  private def updateProgress(run: RunRecord, id: String, status: String, detail: String): Unit = run.synchronized {
    val accumulated = if status == "running" then
      run.stageStartedNanos = run.stageStartedNanos.updated(id, System.nanoTime())
      run.progress.find(_.id == id).map(_.durationMs).getOrElse(0L)
    else
      val elapsed = run.stageStartedNanos.get(id).map(start => math.max(0L, (System.nanoTime() - start) / 1000000L)).getOrElse(0L)
      run.stageStartedNanos -= id
      run.progress.find(_.id == id).map(_.durationMs).getOrElse(0L) + elapsed
    val stage = LocalWebApp.workflowStages.find(_._1 == id).map { case (_, label, kind, description) => StageProgress(id, label, kind, description, status, detail, accumulated) }
      .getOrElse(StageProgress(id, id, "", "", status, detail, accumulated))
    run.progress = run.progress.filterNot(_.id == id) :+ stage
    if status == "failed" then run.failedStep = Some(id)
    else if status == "blocked" && run.failedStep.isEmpty then run.failedStep = Some(id)
    else if status == "running" && run.failedStep.contains(id) then run.failedStep = None
    persistRun(run)
  }

  private def canResumeSwebench(run: RunRecord): Boolean =
    val blockedAtEvaluation = run.failedStep.contains("swebench.evaluate") || run.progress.exists(s => s.id == "swebench.evaluate" && s.status == "blocked")
    val staticPassed = run.progress.exists(s => s.id == "patch.static_verify" && s.status == "completed")
    blockedAtEvaluation && (RepairPipeline.canResumeEvaluation(run.task, workspaceRoot) ||
      RepairPipeline.restoreLegacyCheckpoint(run.task, workspaceRoot, staticPassed))

  private def createBatch(exchange: HttpExchange): Unit =
    batchAdmissionLock.synchronized {
      batches.values().asScala.find(batch => batch.finishedAt == 0L && !batch.stopRequested) match
        case Some(active) =>
          val response = mapper.createObjectNode(); response.put("error", s"배치 ${active.id}가 아직 실행 또는 중단 처리 중입니다. 완료될 때까지 기다리거나 해당 배치에서 중단을 요청하세요.")
          send(exchange, 409, mapper.writeValueAsString(response), "application/json; charset=utf-8")
        case None =>
          val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8).trim
          val request = if body.isEmpty then mapper.createObjectNode() else mapper.readTree(body)
          val mode = if request.path("mode").asText("all") == "sample5" then "sample5" else "all"
          val populationSize = datasetTasks.size
          val selected = if mode == "sample5" then new scala.util.Random().shuffle(datasetTasks).take(math.min(5, populationSize)) else datasetTasks
          val id = UUID.randomUUID().toString
          val batch = BatchRecord(id, selected.map(_.taskId), System.currentTimeMillis(), mode, populationSize)
          batches.put(id, batch)
          persistBatch(batch)
          batchExecutor.submit(new Runnable { def run(): Unit = runBatch(batch, batch.taskIds) })
          val response = mapper.createObjectNode(); response.put("batch_id", id); response.put("status", "queued"); response.put("task_count", batch.taskIds.size); response.put("mode", mode); response.put("population_size", populationSize)
          send(exchange, 202, mapper.writeValueAsString(response), "application/json; charset=utf-8")
    }

  private def stopBatch(exchange: HttpExchange, batch: BatchRecord): Unit =
    require(batch.finishedAt == 0L, "이미 끝난 배치는 중단할 수 없습니다.")
    batch.stopRequested = true
    persistBatch(batch)
    val response = mapper.createObjectNode(); response.put("status", "stopping"); response.put("message", "현재 실행 중인 결함이 끝나면 다음 결함을 시작하지 않습니다.")
    send(exchange, 202, mapper.writeValueAsString(response), "application/json; charset=utf-8")

  private def runBatch(batch: BatchRecord, taskIds: Vector[String]): Unit =
    taskIds.iterator.takeWhile(_ => !batch.stopRequested).foreach { taskId =>
      datasetTasks.find(_.taskId == taskId).foreach { selected =>
        if !batch.stopRequested then
          val task = TaskSpec(selected.taskId, selected.repository, selected.baseCommit, selected.problem, selected.dataset)
          val run = RunRecord(UUID.randomUUID().toString, task, "queued", "배치 실행을 기다리고 있습니다.")
          run.batchId = Some(batch.id)
          run.startedAt = System.currentTimeMillis()
          runs.put(run.id, run)
          persistRun(run)
          execute(run, run.manualResponse)
      }
    }
    cleanupBatchSharedCheckouts(batch)
    batch.finishedAt = System.currentTimeMillis()
    persistBatch(batch)

  private def cleanupBatchSharedCheckouts(batch: BatchRecord): Unit =
    try
      val safeTasks = safeSharedCheckoutTasks(batch)
      val result = WorkspaceCleanup.cleanSharedBases(cacheRoot, workspaceRoot, safeTasks)
      result.removed.foreach { item =>
        try
          val event = mapper.createObjectNode(); event.put("event_type", "shared_checkout_cleaned")
          event.put("path", item.path.toString); event.put("reclaimed_bytes", item.bytes)
          TaskKnowledgeLog.append(workspaceRoot, item.taskId, event)
        catch case _: Exception => ()
      }
      result.failures.foreach { case (item, reason) =>
        try
          val event = mapper.createObjectNode(); event.put("event_type", "shared_checkout_cleanup_failed")
          event.put("path", item.path.toString); event.put("error", reason)
          TaskKnowledgeLog.append(workspaceRoot, item.taskId, event)
        catch case _: Exception => ()
      }
    catch case _: Exception => ()

  private def safeSharedCheckoutTasks(batch: BatchRecord): Vector[WorkspaceCleanup.TaskWorkspace] =
    val tasks = batch.taskIds.flatMap(id => datasetTasks.find(_.taskId == id).map(t => WorkspaceCleanup.TaskWorkspace(t.taskId, t.repository, t.baseCommit)))
    val activeKeys = runs.values().asScala.filter(r => Set("queued", "running")(r.status)).map(r => (r.task.repository, r.task.baseCommit.toLowerCase)).toSet
    tasks.filterNot(t => activeKeys((t.repository, t.baseCommit.toLowerCase)))

  private def refreshBatchStatus(run: RunRecord): Unit = run.batchId.flatMap(id => Option(batches.get(id))).foreach { batch =>
    val members = runs.values().asScala.filter(_.batchId.contains(batch.id)).toVector
    if members.size >= batch.taskIds.size && members.forall(r => !Set("queued", "running")(r.status)) then
      batch.finishedAt = System.currentTimeMillis()
      persistBatch(batch)
  }

  private def resumeIncompleteBatches(): Unit = batches.values().asScala.filter(_.finishedAt == 0L).toVector.sortBy(_.startedAt).foreach { batch =>
    val started = runs.values().asScala.filter(_.batchId.contains(batch.id)).map(_.task.taskId).toSet
    val remaining = batch.taskIds.filterNot(started)
    if batch.stopRequested then
      cleanupBatchSharedCheckouts(batch)
      batch.finishedAt = System.currentTimeMillis()
      persistBatch(batch)
    else if remaining.nonEmpty then batchExecutor.submit(new Runnable { def run(): Unit = runBatch(batch, remaining) })
    else
      batch.finishedAt = System.currentTimeMillis()
      persistBatch(batch)
  }

  private def batchPage(batch: BatchRecord): String =
    val members = runs.values().asScala.toVector.filter(_.batchId.contains(batch.id))
    val done = members.count(r => !Set("queued", "running")(r.status))
    val successes = members.count(_.status == "accepted")
    val failures = members.count(r => Set("failed", "rejected")(r.status))
    val blocked = members.count(_.status == "blocked")
    val elapsed = (if batch.finishedAt > 0 then batch.finishedAt else System.currentTimeMillis()) - batch.startedAt
    def taskDuration(run: RunRecord): Long =
      val end = if run.finishedAt > 0 then run.finishedAt else System.currentTimeMillis()
      math.max(0L, end - run.startedAt)
    def failedStep(run: RunRecord): String = run.failedStep.getOrElse {
      if run.status == "rejected" then "swebench.evaluate"
      else run.progress.find(_.status == "blocked").map(_.id).getOrElse("workflow.startup")
    }
    def category(run: RunRecord): FailureDiagnostics.Category = FailureDiagnostics.classify(run.status, failedStep(run), run.message)
    val rows = members.sortBy(_.startedAt).map { r =>
      val diagnosis = r.status match
        case "accepted" => "수리 성공"
        case "queued" => "대기 중"
        case "running" =>
          val active = r.progress.find(_.status == "running").flatMap(step => LocalWebApp.workflowStages.find(_._1 == step.id).map(_._2))
          active.map(label => s"진행 중 · $label").getOrElse("진행 중")
        case _ => category(r).label
      s"<tr><td><a href='/runs/${escape(r.id)}'>${escape(r.task.taskId)}</a></td><td>${escape(r.status)}</td><td>${escape(diagnosis)}</td><td>${formatDuration(taskDuration(r))}</td><td>${escape(r.message.take(220))}</td></tr>"
    }.mkString
    val finishedRuns = members.filter(r => !Set("queued", "running")(r.status))
    val durations = finishedRuns.map(taskDuration).sorted
    val meanMs = if durations.isEmpty then 0L else durations.sum / durations.size
    val medianMs = if durations.isEmpty then 0L else durations(durations.size / 2)
    val categories = finishedRuns.filterNot(_.status == "accepted").groupBy(r => category(r).code)
      .values.toVector.sortBy(group => -group.size)
      .map { group =>
        val diagnosis = category(group.head)
        s"<li><b>${escape(diagnosis.label)}: ${group.size}</b><br>${escape(diagnosis.nextAction)}</li>"
      }.mkString
    val slowestTasks = finishedRuns.sortBy(r => -taskDuration(r)).take(10).map { r =>
      s"<li><a href='/runs/${escape(r.id)}'>${escape(r.task.taskId)}</a> · ${formatDuration(taskDuration(r))} · ${escape(category(r).label)}</li>"
    }.mkString
    val stageTotals = members.flatMap(_.progress).filter(_.durationMs > 0L)
      .groupMapReduce(_.id)(stage => (stage.durationMs, 1)) { case ((totalA, countA), (totalB, countB)) => (totalA + totalB, countA + countB) }
      .toVector.sortBy { case (_, (duration, _)) => -duration }.take(10)
      .map { case (id, (duration, count)) =>
        val label = LocalWebApp.workflowStages.find(_._1 == id).map(_._2).getOrElse(id)
        s"<li>${escape(label)} · 누계 ${formatDuration(duration)} · 평균 ${formatDuration(duration / count)} (${count}회)</li>"
      }.mkString
    val diagnostics = if done > 0 then
      s"""<section><h2>배치 결과 분석</h2><p>완료 결함 평균: ${formatDuration(meanMs)} · 중앙값: ${formatDuration(medianMs)}</p>
         |<h3>실패·차단 유형</h3>${if categories.nonEmpty then s"<ul>$categories</ul>" else "<p>실패·차단 없음</p>"}
         |<h3>가장 오래 걸린 결함 (최대 10개)</h3>${if slowestTasks.nonEmpty then s"<ol>$slowestTasks</ol>" else "<p>완료 항목 없음</p>"}
         |<h3>누적 소요가 긴 단계 (최대 10개)</h3>${if stageTotals.nonEmpty then s"<ol>$stageTotals</ol>" else "<p>단계 시간 기록 없음</p>"}</section>""".stripMargin
      else ""
    val samplePrediction =
      if batch.mode != "sample5" then ""
      else if finishedRuns.isEmpty then "<section><h2>전체 수행 예측</h2><p>샘플 결과가 하나 이상 완료되면 예상 시간을 계산합니다.</p></section>"
      else
        val observed = finishedRuns.size.toDouble
        val population = batch.populationSize.toDouble
        val expectedAccepted = successes.toDouble / observed * population
        val expectedFailures = failures.toDouble / observed * population
        val expectedBlocked = blocked.toDouble / observed * population
        val meanSampleMs = finishedRuns.map(taskDuration).sum.toDouble / observed
        val projectedTotalMs = meanSampleMs * population
        s"""<section><h2>전체 수행 예측</h2>
           |<p>무작위 샘플 완료 ${finishedRuns.size} / ${batch.taskIds.size}개를 기준으로, 전체 ${batch.populationSize}개를 처음부터 수행했을 때를 추정합니다.</p>
           |<ul><li>예상 전체 소요: 약 ${formatDuration(projectedTotalMs.toLong)}</li>
           |<li>예상 성공: 약 ${expectedAccepted.formatted("%.1f")}개 · 실패: 약 ${expectedFailures.formatted("%.1f")}개 · 차단/미판정: 약 ${expectedBlocked.formatted("%.1f")}개</li></ul>
           |<p>표본 ${batch.taskIds.size}개 기반의 단순 추정치입니다. 실제 결함별 난이도와 표본 변동에 따라 결과가 달라집니다.</p></section>""".stripMargin
    val refresh = if batch.finishedAt == 0L then "<meta http-equiv='refresh' content='5'>" else ""
    val stopControl = if batch.finishedAt == 0L && !batch.stopRequested then
      s"<button id='stop-batch' onclick=\"stopBatch()\">배치 중단</button><span id='stop-message'>현재 결함을 마친 뒤 중단합니다.</span><script>async function stopBatch(){const b=document.getElementById('stop-batch');b.disabled=true;const r=await fetch('/batches/${escape(batch.id)}/stop',{method:'POST'});const x=await r.json();document.getElementById('stop-message').textContent=r.ok?x.message:(x.error||'중단 요청 실패');}</script>"
      else if batch.stopRequested && batch.finishedAt == 0L then "<p><b>중단 요청됨:</b> 현재 결함이 끝나면 다음 결함은 시작하지 않습니다.</p>"
      else if batch.stopRequested then "<p><b>배치가 중단되었습니다.</b> 실행하지 않은 결함은 시작되지 않았습니다.</p>"
      else ""
    val cleaned = members.count(_.workspaceCleaned)
    val cleanup = if batch.finishedAt > 0L then
      s"""<section><h2>실행 작업 공간 정리</h2>
         |<p>결함별 developer 작업 트리와 재사용 가능한 공유 기준 checkout을 정리합니다. 패치, LLM 프롬프트·응답, 판단 로그, SWE-bench 결과·로그와 공유 bare Git 미러는 보존합니다. 격리 테스트를 재개할 때 developer 작업 트리는 미러와 저장된 패치에서 복원합니다.</p>
         |<button id="cleanup-preview">정리 용량 미리보기</button><button id="cleanup-confirm" disabled>미리보기 후 정리</button><pre id="cleanup-result"></pre>
         |<script>
         |const previewButton=document.getElementById('cleanup-preview'), cleanupButton=document.getElementById('cleanup-confirm'), output=document.getElementById('cleanup-result');
         |previewButton.onclick=async()=>{const r=await fetch('/batches/${escape(batch.id)}/cleanup-preview');const x=await r.json();if(!r.ok){output.textContent=x.error||'미리보기를 불러오지 못했습니다.';return}output.textContent=`결함별 worktree: ${'$'}{x.worktree_count}개 · 공유 기준 checkout: ${'$'}{x.shared_checkout_count}개 · 예상 공간 회수: ${'$'}{(x.estimated_bytes/1024/1024).toFixed(1)} MiB · 진행 중 작업: ${'$'}{x.skipped_task_count}개`;cleanupButton.disabled=x.worktree_count+x.shared_checkout_count===0};
         |cleanupButton.onclick=async()=>{if(!confirm('재생성할 수 있는 Git worktree를 삭제합니다. 패치와 로그, 공유 bare 미러는 보존됩니다. 계속할까요?'))return;cleanupButton.disabled=true;const r=await fetch('/batches/${escape(batch.id)}/cleanup',{method:'POST'});const x=await r.json();output.textContent=r.ok?`worktree 제거: ${'$'}{x.removed_count}개 · 공유 checkout 제거: ${'$'}{x.shared_checkout_removed_count}개 · 회수 공간: ${'$'}{(x.reclaimed_bytes/1024/1024).toFixed(1)} MiB · 오류: ${'$'}{x.failure_count}개`:x.error||'정리 실패';location.reload()};
         |</script><p>이 배치에서 이미 정리된 실행: $cleaned / ${members.size}</p></section>""".stripMargin
    else ""
    val title = if batch.mode == "sample5" then "무작위 샘플 배치" else "전체 결함 배치 실행"
    val scope = if batch.mode == "sample5" then s"무작위 ${batch.taskIds.size}개 / 전체 ${batch.populationSize}개" else s"전체 ${batch.taskIds.size}개"
    page(title, s"""$refresh<p><a href='/'>← 작업 목록</a></p><h1>$title</h1>
      <p>대상: $scope</p><p>진행: $done / ${batch.taskIds.size}</p><p>성공: $successes · 실패: $failures · 차단/미판정: $blocked</p><p>경과 시간: ${formatDuration(elapsed)}</p>$stopControl
      $samplePrediction$diagnostics$cleanup<table><thead><tr><th>결함</th><th>상태</th><th>실패 분류</th><th>소요 시간</th><th>메시지</th></tr></thead><tbody>$rows</tbody></table>""")

  private def cleanupTasks(batch: BatchRecord): (Vector[DatasetTask], Set[String]) =
    require(batch.finishedAt > 0L, "실행 중인 배치는 정리할 수 없습니다.")
    val ids = batch.taskIds.toSet
    val preserved = runs.values().asScala.filter(r => ids(r.task.taskId) && Set("queued", "running", "blocked")(r.status)).map(_.task.taskId).toSet
    (datasetTasks.filter(t => ids(t.taskId) && !preserved(t.taskId)), preserved)

  private def taskWorkspaces(tasks: Vector[DatasetTask]): Vector[WorkspaceCleanup.TaskWorkspace] =
    tasks.map(t => WorkspaceCleanup.TaskWorkspace(t.taskId, t.repository, t.baseCommit))

  private def cleanupPreview(batch: BatchRecord): com.fasterxml.jackson.databind.node.ObjectNode =
    val (tasks, active) = cleanupTasks(batch)
    val taskPreview = WorkspaceCleanup.preview(cacheRoot, workspaceRoot, taskWorkspaces(tasks))
    val sharedPreview = WorkspaceCleanup.previewSharedBases(cacheRoot, workspaceRoot, safeSharedCheckoutTasks(batch))
    val preview = WorkspaceCleanup.Preview((taskPreview.candidates ++ sharedPreview.candidates).distinctBy(_.path), taskPreview.skipped ++ sharedPreview.skipped)
    val node = mapper.createObjectNode()
    node.put("worktree_count", taskPreview.candidates.size); node.put("shared_checkout_count", sharedPreview.candidates.size)
    node.put("estimated_bytes", preview.bytes); node.put("skipped_task_count", active.size)
    node.put("skipped_count", preview.skipped.size)
    val details = node.putArray("skipped"); preview.skipped.foreach(details.add)
    node

  private def cleanupBatch(exchange: HttpExchange, batch: BatchRecord): Unit =
    val (tasks, active) = cleanupTasks(batch)
    val plan = WorkspaceCleanup.preview(cacheRoot, workspaceRoot, taskWorkspaces(tasks))
    val result = WorkspaceCleanup.clean(cacheRoot, workspaceRoot, taskWorkspaces(tasks))
    val sharedTasks = safeSharedCheckoutTasks(batch)
    val sharedPlan = WorkspaceCleanup.previewSharedBases(cacheRoot, workspaceRoot, sharedTasks)
    val sharedResult = WorkspaceCleanup.cleanSharedBases(cacheRoot, workspaceRoot, sharedTasks)
    val removedCounts = result.removed.groupMapReduce(_.taskId)(_ => 1)(_ + _)
    tasks.filter(t => removedCounts.getOrElse(t.taskId, 0) > 0).foreach { task =>
      runs.values().asScala.filter(_.task.taskId == task.taskId).foreach { run =>
        run.workspaceCleaned = true
        persistRun(run)
      }
    }
    val node = mapper.createObjectNode(); node.put("removed_count", result.removed.size); node.put("shared_checkout_removed_count", sharedResult.removed.size)
    node.put("reclaimed_bytes", result.bytes + sharedResult.bytes); node.put("failure_count", result.failures.size + sharedResult.failures.size); node.put("skipped_task_count", active.size)
    val failures = node.putArray("failures")
    (result.failures ++ sharedResult.failures).foreach { case (candidate, reason) =>
      val item = failures.addObject(); item.put("path", candidate.path.toString); item.put("reason", reason)
    }
    val skipped = node.putArray("skipped")
    (plan.skipped ++ sharedPlan.skipped).foreach(skipped.add)
    send(exchange, 200, mapper.writeValueAsString(node), "application/json; charset=utf-8")

  private def formatDuration(ms: Long): String =
    val seconds = math.max(0L, ms / 1000)
    f"${seconds / 3600}%02d:${(seconds % 3600) / 60}%02d:${seconds % 60}%02d"

  private def runDirectory(run: RunRecord): Path = workspaceRoot.resolve(run.task.taskId).resolve("ui-runs")
  private def runFile(run: RunRecord): Path = runDirectory(run).resolve(s"${run.id}.json")
  private def localizationFile(run: RunRecord): Path = runDirectory(run).resolve(s"${run.id}-localization.json")

  private def manualPacketMatchesFailure(packet: Path, failedStep: String): Boolean =
    try
      val step = mapper.readTree(Files.readString(packet)).path("step_id").asText("")
      (step, failedStep) match
        case ("localization.files", "localization.files" | "localization.validate.files") => true
        case ("localization.symbols", "localization.symbols" | "localization.validate.symbols") => true
        case ("patch.propose", "patch.propose" | "patch.apply") => true
        case _ => false
    catch case _: Exception => false

  private def persistRun(run: RunRecord): Unit = synchronized {
    try
      val node = mapper.createObjectNode()
      node.put("id", run.id); node.put("task_id", run.task.taskId); node.put("repository", run.task.repository); node.put("base_commit", run.task.baseCommit)
      node.put("problem", run.task.problem); node.put("dataset", run.task.dataset); node.put("status", run.status); node.put("message", run.message)
      node.put("workspace_cleaned", run.workspaceCleaned)
      node.put("started_at", run.startedAt); node.put("finished_at", run.finishedAt)
      run.batchId.foreach(node.put("batch_id", _)); run.failedStep.foreach(node.put("failed_step", _))
      run.manualPacket.foreach(p => node.put("manual_packet", p.toString)); run.manualPrompt.foreach(node.put("manual_prompt", _)); run.manualResponse.foreach(p => node.put("manual_response", p.toString))
      val progress = node.putArray("progress")
      run.progress.foreach { step => val item = progress.addObject(); item.put("id", step.id); item.put("label", step.label); item.put("kind", step.kind); item.put("description", step.description); item.put("status", step.status); item.put("detail", step.detail); item.put("duration_ms", step.durationMs) }
      Files.createDirectories(runDirectory(run))
      Files.writeString(runFile(run), mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node), StandardCharsets.UTF_8)
    catch case _: Exception => ()
  }

  private def saveLocalization(run: RunRecord, localized: LocalizationRun): Unit =
    val node = mapper.createObjectNode()
    node.put("base_repository", localized.baseRepository.toString); node.put("snapshot_root", localized.snapshot.root.toString)
    val files = node.putArray("files"); localized.snapshot.files.foreach(files.add)
    node.put("summary", localized.report.summary); node.put("uncertainty", localized.report.uncertainty)
    val candidates = node.putArray("candidates")
    localized.report.candidates.foreach { c =>
      val item = candidates.addObject(); item.put("path", c.path); item.put("rank", c.rank); item.put("reason", c.reason)
      c.embeddingScore.foreach(item.put("embedding_score", _)); c.evidence.foreach(item.put("evidence", _)); c.symbol.foreach(item.put("symbol", _))
    }
    val order = node.putObject("work_order"); order.put("id", localized.workOrder.id)
    val allowed = order.putArray("allowed_paths"); localized.workOrder.allowedPaths.foreach(allowed.add)
    val checks = order.putArray("required_checks"); localized.workOrder.requiredChecks.foreach(checks.add)
    val prohibited = order.putArray("prohibited_changes"); localized.workOrder.prohibitedChanges.foreach(prohibited.add)
    Files.createDirectories(runDirectory(run))
    Files.writeString(localizationFile(run), mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node), StandardCharsets.UTF_8)

  private def loadLocalization(run: RunRecord): Option[LocalizationRun] =
    val path = localizationFile(run)
    if !Files.isRegularFile(path) then None
    else
      val n = mapper.readTree(Files.readString(path, StandardCharsets.UTF_8))
      val candidates = n.path("candidates").elements().asScala.map { c =>
        LocalizationCandidate(c.path("path").asText(), c.path("rank").asInt(), c.path("reason").asText(),
          Option(c.get("embedding_score")).filterNot(_.isNull).map(_.asDouble()), Option(c.get("evidence")).filterNot(_.isNull).map(_.asText()), Option(c.get("symbol")).filterNot(_.isNull).map(_.asText()))
      }.toVector
      val wo = n.path("work_order")
      val strings = (node: com.fasterxml.jackson.databind.JsonNode) => node.elements().asScala.map(_.asText()).toVector
      Some(LocalizationRun(run.task, Path.of(n.path("base_repository").asText()),
        RepositorySnapshot(Path.of(n.path("snapshot_root").asText()), strings(n.path("files"))),
        LocalizationReport(candidates, n.path("summary").asText(), n.path("uncertainty").asText()),
        WorkOrder(wo.path("id").asText(), strings(wo.path("allowed_paths")), strings(wo.path("required_checks")), strings(wo.path("prohibited_changes")))))

  private def persistBatch(batch: BatchRecord): Unit =
    val path = workspaceRoot.resolve("ui-batches").resolve(s"${batch.id}.json")
    val node = mapper.createObjectNode(); node.put("id", batch.id); node.put("started_at", batch.startedAt); node.put("finished_at", batch.finishedAt)
    node.put("mode", batch.mode); node.put("population_size", batch.populationSize); node.put("stop_requested", batch.stopRequested)
    val ids = node.putArray("task_ids"); batch.taskIds.foreach(ids.add)
    Files.createDirectories(path.getParent)
    Files.writeString(path, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node), StandardCharsets.UTF_8)

  private def loadArtifacts(taskId: String): Vector[LlmArtifact] =
    val directory = workspaceRoot.resolve(taskId).resolve("llm-artifacts")
    if !Files.isDirectory(directory) then Vector.empty
    else
      val stream = Files.list(directory)
      try
        stream.iterator().asScala.toVector.filter(_.getFileName.toString.endsWith("_prompt.txt")).flatMap { prompt =>
          val name = prompt.getFileName.toString.stripSuffix("_prompt.txt")
          val step = if name.startsWith("patch_propose") then "patch.propose" else name.replace('_', '.')
          val response = directory.resolve(s"${name}_response.json")
          val knowledge = TaskKnowledgeLog.path(workspaceRoot, taskId)
          Some(LlmArtifact(step, prompt, Option.when(Files.isRegularFile(response))(response), Option.when(Files.isRegularFile(knowledge))(knowledge)))
        }.groupBy(_.stepId).values.map(_.last).toVector
      finally stream.close()

  private def restoreRuns(): Unit =
    if !Files.isDirectory(workspaceRoot) then return
    val stream = Files.list(workspaceRoot)
    try stream.iterator().asScala.filter(Files.isDirectory(_)).foreach { taskDir =>
      val records = taskDir.resolve("ui-runs")
      if Files.isDirectory(records) then
        val entries = Files.list(records)
        try entries.iterator().asScala.filter(p => p.toString.endsWith(".json") && !p.getFileName.toString.endsWith("-localization.json")).foreach { p =>
          try
            val n = mapper.readTree(Files.readString(p, StandardCharsets.UTF_8))
            val task = TaskSpec(n.path("task_id").asText(), n.path("repository").asText(), n.path("base_commit").asText(), n.path("problem").asText(), n.path("dataset").asText())
            val run = RunRecord(n.path("id").asText(), task, n.path("status").asText(), n.path("message").asText())
            run.workspaceCleaned = n.path("workspace_cleaned").asBoolean(false)
            run.startedAt = n.path("started_at").asLong(); run.finishedAt = n.path("finished_at").asLong()
            run.batchId = Option(n.get("batch_id")).filterNot(_.isNull).map(_.asText()); run.failedStep = Option(n.get("failed_step")).filterNot(_.isNull).map(_.asText())
            run.manualPacket = Option(n.get("manual_packet")).filterNot(_.isNull).map(v => Path.of(v.asText())); run.manualPrompt = Option(n.get("manual_prompt")).filterNot(_.isNull).map(_.asText())
            run.manualResponse = Option(n.get("manual_response")).filterNot(_.isNull).map(v => Path.of(v.asText()))
            run.progress = n.path("progress").elements().asScala.map(x => StageProgress(x.path("id").asText(), x.path("label").asText(), x.path("kind").asText(), x.path("description").asText(), x.path("status").asText(), x.path("detail").asText(), x.path("duration_ms").asLong())).toVector
            run.failedStep = run.failedStep.orElse(
              run.progress.find(s => s.id == "swebench.evaluate" && Set("failed", "blocked")(s.status)).map(_.id)
                .orElse(run.progress.find(_.status == "failed").map(_.id))
            )
            run.llmArtifacts = loadArtifacts(task.taskId)
            if Set("running", "queued")(run.status) then
              run.status = "failed"; run.message = "서버가 재시작되어 중단됐습니다. 저장된 단계부터 다시 시작할 수 있습니다."; run.finishedAt = System.currentTimeMillis()
              run.progress.find(_.status == "running").foreach(s => updateProgress(run, s.id, "failed", run.message))
            run.result = loadLocalization(run)
            if run.manualPacket.isEmpty then
              val packet = workspaceRoot.resolve(task.taskId).resolve("manual-llm/localization_request.json")
              if Files.isRegularFile(packet) && manualPacketMatchesFailure(packet, run.failedStep.getOrElse("")) then
                run.manualPacket = Some(packet)
                run.manualPrompt = Option(mapper.readTree(Files.readString(packet)).path("prompt").asText(null))
            runs.put(run.id, run); persistRun(run)
          catch case _: Exception => ()
        } finally entries.close()
    } finally stream.close()
    val batchDir = workspaceRoot.resolve("ui-batches")
    if Files.isDirectory(batchDir) then
      val entries = Files.list(batchDir)
      try entries.iterator().asScala.filter(_.toString.endsWith(".json")).foreach { p =>
        try
          val n = mapper.readTree(Files.readString(p)); val tasks = n.path("task_ids").elements().asScala.map(_.asText()).toVector
          val batch = BatchRecord(
            n.path("id").asText(), tasks, n.path("started_at").asLong(),
            n.path("mode").asText("all"), n.path("population_size").asInt(tasks.size),
            n.path("stop_requested").asBoolean(false), n.path("finished_at").asLong()
          )
          batches.put(batch.id, batch)
        catch case _: Exception => ()
      } finally entries.close()

  private def indexPage(): String =
    val options = datasetTasks.map(task => s"<option value='${escape(task.taskId)}'>${escape(task.taskId)} · ${escape(task.repository)}</option>").mkString
    val recent = runs.values().asScala.toVector.sortBy(_.startedAt).reverse.take(20).map { run =>
      s"<li><a href='/runs/${escape(run.id)}'>${escape(run.task.taskId)} · ${escape(run.task.repository)}</a> — ${escape(run.status)}</li>"
    }.mkString
    val recentBatches = batches.values().asScala.toVector.sortBy(_.startedAt).reverse.take(10).map(b => s"<li><a href='/batches/${escape(b.id)}'>${escape(b.id.take(8))} · ${b.taskIds.size}개 결함 배치</a></li>").mkString
    page("단일 결함 수리 · Scala", s"""
      <h1>Agentless 결함 수리</h1>
      <p>기준 커밋에서 파일 후보를 찾고 로컬 Ollama 임베딩 및 채팅을 사용합니다.</p>
      <form id="task-form">
        <label>SWE-Bench Lite test.jsonl 태스크 선택<select name="task_id" required><option value="">태스크 선택</option>$options</select></label>
        <div id="task-preview">태스크를 선택하면 결함 설명이 표시됩니다.</div>
        <button id="start" disabled>위치 찾기 실행</button><span id="message"></span>
      </form>
      <section><h2>결함 배치 실행</h2><p>전체 실행 또는 무작위 5개 샘플 실행을 선택할 수 있습니다. 샘플 결과로 전체 수행 시간과 결과 수를 단순 추정합니다.</p><button id="run-all">전체 결함 실행</button><button id="run-sample">무작위 5개로 예측</button><span id="batch-message"></span></section>
      <script>
      const taskSelect=document.querySelector('[name=task_id]'), preview=document.getElementById('task-preview'), startButton=document.getElementById('start');
      taskSelect.addEventListener('change',async()=>{startButton.disabled=true;if(!taskSelect.value){preview.textContent='태스크를 선택하세요.';return}const r=await fetch('/api/tasks/'+encodeURIComponent(taskSelect.value));const t=await r.json();if(!r.ok){preview.textContent='태스크를 불러오지 못했습니다.';return}preview.replaceChildren();const meta=document.createElement('p');const bold=document.createElement('b');bold.textContent=t.repository+' @ '+t.base_commit;meta.append(bold);const problem=document.createElement('pre');problem.style.whiteSpace='pre-wrap';problem.textContent=t.problem;preview.append(meta,problem);startButton.disabled=false});
      document.getElementById('task-form').addEventListener('submit',async e=>{e.preventDefault();const b=startButton;b.disabled=true;try{const r=await fetch('/runs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({task_id:taskSelect.value})});const x=await r.json();if(!r.ok)throw new Error(x.error||'실행 요청 실패');location.href='/runs/'+x.run_id}catch(err){document.getElementById('message').textContent=err.message;b.disabled=false}})
      async function startBatch(mode,button){button.disabled=true;try{const r=await fetch('/batches',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mode})}),x=await r.json();if(!r.ok)throw new Error(x.error||'배치 요청 실패');location.href='/batches/'+x.batch_id}catch(err){document.getElementById('batch-message').textContent=err.message;button.disabled=false}}
      document.getElementById('run-all').addEventListener('click',e=>startBatch('all',e.currentTarget));
      document.getElementById('run-sample').addEventListener('click',e=>startBatch('sample5',e.currentTarget));
      </script>
      <h2>최근 실행</h2><ul>$recent</ul>
      <h2>최근 배치</h2><ul>$recentBatches</ul>
      """)

  private def runPage(run: RunRecord): String =
    val candidates = run.result.toVector.flatMap(_.report.candidates).map { c =>
      val score = c.embeddingScore.map(v => f" · embedding $v%.4f").getOrElse("")
      val symbol = c.symbol.map(s => s" · <code>${escape(s)}</code>").getOrElse("")
      s"<li><strong>${escape(c.path)}</strong>$symbol — ${escape(c.reason)}$score</li>"
    }.mkString
    val order = run.result.map(_.workOrder).map(w => s"<h3>WorkOrder ${escape(w.id)}</h3><p>허용 경로: ${w.allowedPaths.map(escape).mkString(", ")}</p><p>필수 검사: ${w.requiredChecks.map(escape).mkString(", ")}</p>").getOrElse("")
    val repair = run.repair.map { r =>
      val checks = r.staticChecks.map(c => s"<li>${escape(c.name)}: ${escape(c.status)} ${escape(c.detail)}</li>").mkString
      s"<section><h2>패치 및 테스트</h2><p>결과: <b>${escape(r.finalStatus)}</b></p><p>근본 원인: ${escape(r.rootCause)}</p><p>테스트: ${escape(r.testResult.status)} — ${escape(r.testResult.detail)}</p><ul>$checks</ul><h3>Unified diff</h3><pre style='white-space:pre-wrap'>${escape(r.unifiedDiff)}</pre></section>"
    }.getOrElse("")
    val manualDescription = if run.workspaceCleaned then "제출한 응답으로 저장소 작업 트리를 다시 만들고, 저장된 LLM 응답을 재사용해 실패 지점부터 재시도합니다." else
      "아래 프롬프트를 외부 LLM에 요청한 뒤 반환된 JSON 객체를 입력하세요."
    val manualForm = if run.status == "failed" && run.manualPacket.nonEmpty then
      s"""<section><h2>외부 LLM 응답으로 재개</h2>
         |<p>$manualDescription 프롬프트 파일: <code>${escape(run.manualPacket.get.toString)}</code></p>
         |<label for="external-prompt">외부 LLM 요청 프롬프트</label><textarea id="external-prompt" rows="16" readonly>${escape(run.manualPrompt.getOrElse("요청 프롬프트를 불러오지 못했습니다. 요청 패킷 파일을 확인하세요."))}</textarea>
         |<button type="button" onclick="navigator.clipboard.writeText(document.getElementById('external-prompt').value)">프롬프트 복사</button>
         |<label for="response">외부 LLM 응답 JSON</label><textarea id="response" rows="12" placeholder='프롬프트의 RESPONSE JSON SCHEMA에 맞는 JSON 객체'></textarea>
         |<button onclick="resumeRun()">응답 제출 후 재개</button><p id="resume-status"></p>
         |<script>async function resumeRun(){const r=await fetch('/runs/${escape(run.id)}/manual',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({response:document.getElementById('response').value})});document.getElementById('resume-status').textContent=r.ok?'재개했습니다. 이 페이지가 자동 갱신됩니다.':await r.text();}</script></section>""".stripMargin
    else ""
    val resumeTestOnly = canResumeSwebench(run)
    val canResume = (run.status == "failed" && run.manualPacket.isEmpty) || (run.status == "blocked" && resumeTestOnly)
    val checkpointResume = if canResume then
      val heading = if resumeTestOnly then "SWE-bench 격리 테스트만 재개" else "저장된 체크포인트에서 재개"
      val description = if resumeTestOnly then "패치와 정적 검사 결과를 재사용하고 테스트만 다시 실행합니다."
        else if run.workspaceCleaned then "저장소 작업 트리를 복원하고 기존 LLM 산출물을 재사용해 실패 지점을 다시 실행합니다."
        else "완료된 저장소 조사, 임베딩, 위치 찾기 결과를 재사용합니다."
      s"<section><h2>$heading</h2><p>$description</p><button onclick=\"resumeCheckpoint()\">재개</button><p id='checkpoint-status'></p><script>async function resumeCheckpoint(){const r=await fetch('/runs/${escape(run.id)}/resume',{method:'POST'});document.getElementById('checkpoint-status').textContent=r.ok?'재개했습니다.':'재개하지 못했습니다.';if(r.ok)location.reload()}</script></section>"
      else ""
    val refresh = if Set("queued", "running")(run.status) then "<meta http-equiv='refresh' content='3'>" else ""
    val runEnd = if run.finishedAt > 0 then run.finishedAt else System.currentTimeMillis()
    val runDuration = math.max(0L, runEnd - run.startedAt)
    val diagnosticStep = run.failedStep.getOrElse(if run.status == "rejected" then "swebench.evaluate" else "workflow.startup")
    val diagnostic = FailureDiagnostics.classify(run.status, diagnosticStep, run.message)
    val progressList = run.progress.sortBy(s => LocalWebApp.workflowStages.indexWhere(_._1 == s.id)).map { step =>
      val marker = if step.kind == "llm" then "★ LLM" else if step.kind == "embedding" then "◇ 임베딩" else ""
      val artifactLinks = run.llmArtifacts.find(_.stepId == step.id).map { artifact =>
        val prompt = s"<a href='/runs/${escape(run.id)}/llm/${escape(step.id)}/prompt' target='_blank'>프롬프트 보기</a>"
        val response = artifact.responsePath.map(_ => s"<a href='/runs/${escape(run.id)}/llm/${escape(step.id)}/response' target='_blank'>응답 보기</a>").getOrElse("")
        val knowledge = artifact.knowledgePath.map(_ => s"<a href='/runs/${escape(run.id)}/llm/${escape(step.id)}/knowledge' target='_blank'>판단 로그 보기</a>").getOrElse("")
        s"<p class='llm-links'>$prompt $response $knowledge</p>"
      }.getOrElse("")
      s"<li class='${escape(step.status)}'><b>${escape(step.label)}</b> <span>${escape(marker)}</span> — ${escape(step.status)}${if step.durationMs > 0 then s" · ${formatDuration(step.durationMs)}" else ""}<p class='stage-description'>${escape(step.description)}</p>${if step.detail.nonEmpty then s"<p>${escape(step.detail)}</p>" else ""}$artifactLinks</li>"
    }.mkString
    page(s"${run.task.taskId} · 실행", s"""$refresh
      <p><a href="/">← 작업 목록</a></p><h1>${escape(run.task.taskId)}</h1>
      <p>상태: <strong>${escape(run.status)}</strong> · 실행 시간: ${formatDuration(runDuration)}</p><p>${escape(run.message)}</p>
      ${if run.workspaceCleaned then "<p>완료된 실행의 Git 작업 트리를 정리했습니다. 패치와 로그는 보존했고, 재개할 때 필요한 저장소 작업 트리는 캐시에서 다시 준비합니다.</p>" else ""}
      ${if Files.isRegularFile(TaskKnowledgeLog.path(workspaceRoot, run.task.taskId)) then s"<p><a href='/runs/${escape(run.id)}/knowledge' target='_blank'>한국어 판단·수리 기록 보기</a> · <a href='/runs/${escape(run.id)}/knowledge.jsonl' target='_blank'>원본 JSONL</a></p>" else ""}
      ${if Set("failed", "rejected", "blocked")(run.status) then s"<section class='failure'><b>실패 분류:</b> ${escape(diagnostic.label)}${run.failedStep.map(step => s" · 단계: ${escape(step)}").getOrElse("")}<p>${escape(diagnostic.nextAction)}</p></section>" else ""}
      <section><h2>전체 Workflow 진행</h2><p>★는 LLM 요청, ◇는 로컬 임베딩 작업입니다.</p><ol class='progress'>$progressList</ol></section>
      <dl><dt>저장소</dt><dd>${escape(run.task.repository)}@${escape(run.task.baseCommit)}</dd></dl>
      ${if candidates.nonEmpty then s"<h2>위치 후보</h2><ol>$candidates</ol>" else ""}$order$repair$manualForm$checkpointResume
      """)

  private def page(title: String, body: String): String =
    s"""<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)}</title>
       |<style>body{font:16px system-ui;max-width:1000px;margin:2rem auto;padding:0 1rem;color:#172033}label{display:block;margin:1rem 0}input,textarea{display:block;width:100%;box-sizing:border-box;padding:.7rem;margin-top:.35rem}button{padding:.7rem 1rem;background:#183b72;color:white;border:0;border-radius:5px;cursor:pointer}section,form{padding:1rem;border:1px solid #ccd3df;border-radius:8px;margin:1rem 0}.progress li{padding:.55rem;border-bottom:1px solid #ddd}.progress p{margin:.25rem 0}.stage-description{color:#526078}.llm-links a{margin-right:1rem}.progress .running{background:#fff7d6}.progress .failed,.failure{color:#b42318;background:#fff0f0}.progress .completed{color:#167345}code{overflow-wrap:anywhere}table{width:100%;border-collapse:collapse}th,td{text-align:left;border-bottom:1px solid #ddd;padding:.5rem}pre{white-space:pre-wrap}</style></head><body>$body</body></html>""".stripMargin

  private def redirect(exchange: HttpExchange, location: String): Unit =
    exchange.getResponseHeaders.add("Location", location)
    exchange.sendResponseHeaders(303, -1)

  private def serveLlmArtifact(exchange: HttpExchange, path: String): Unit =
    val parts = path.split("/")
    val runId = parts(2)
    val stepId = java.net.URLDecoder.decode(parts(4), StandardCharsets.UTF_8)
    val kind = parts(5)
    if kind == "knowledge" then
      Option(runs.get(runId)).fold(send(exchange, 404, "Run not found"))(run => html(exchange, knowledgePage(run)))
    else Option(runs.get(runId)).flatMap(_.llmArtifacts.find(_.stepId == stepId)).flatMap { artifact =>
      kind match
        case "prompt" => Some(artifact.promptPath)
        case "response" => artifact.responsePath
        case _ => None
    }.filter(Files.isRegularFile(_)).fold(send(exchange, 404, "LLM artifact not found")) { file =>
      send(exchange, 200, Files.readString(file, StandardCharsets.UTF_8), "text/plain; charset=utf-8")
    }

  private def serveTaskKnowledge(exchange: HttpExchange, path: String): Unit =
    val runId = path.stripPrefix("/runs/").stripSuffix("/knowledge")
    Option(runs.get(runId)).fold(send(exchange, 404, "Run not found"))(run => html(exchange, knowledgePage(run)))

  private def serveRawTaskKnowledge(exchange: HttpExchange, path: String): Unit =
    val runId = path.stripPrefix("/runs/").stripSuffix("/knowledge.jsonl")
    Option(runs.get(runId)).map(run => TaskKnowledgeLog.path(workspaceRoot, run.task.taskId)).filter(Files.isRegularFile(_))
      .fold(send(exchange, 404, "Task knowledge log not found")) { file =>
        send(exchange, 200, Files.readString(file, StandardCharsets.UTF_8), "application/x-ndjson; charset=utf-8")
      }

  private def knowledgePage(run: RunRecord): String =
    val log = TaskKnowledgeLog.path(workspaceRoot, run.task.taskId)
    val records = if Files.isRegularFile(log) then
      Files.readAllLines(log, StandardCharsets.UTF_8).asScala.toVector.filter(_.trim.nonEmpty).flatMap { line =>
        try Some(mapper.readTree(line)) catch case _: Exception => None
      }
    else Vector.empty
    val timeline = records.map(event => renderKnowledgeEvent(run, event)).mkString
    page(s"${run.task.taskId} · 판단 및 수리 기록", s"""
      <p><a href='/runs/${escape(run.id)}'>← 실행 화면</a> · <a href='/runs/${escape(run.id)}/knowledge.jsonl'>원본 JSONL 다운로드</a></p>
      <h1>${escape(run.task.taskId)} 판단·수리 기록</h1>
      <p>결함 저장소의 기준 커밋, 검색 후보, LLM 프롬프트 구성, 판단 근거와 검증 결과를 시간순으로 보여줍니다.</p>
      <p>근거 요약은 제공된 이슈·코드 문맥에 기반합니다. 각 이벤트의 상세 항목을 펼치면 실제 요청과 프롬프트 원문도 확인할 수 있습니다.</p>
      ${if records.isEmpty then "<p>아직 기록된 이벤트가 없습니다.</p>" else s"<ol class='knowledge-timeline'>$timeline</ol>"}
      """)

  private def renderKnowledgeEvent(run: RunRecord, event: JsonNode): String =
    val eventType = event.path("event_type").asText("")
    val step = event.path("step_id").asText("")
    val failure = FailureDiagnostics.classify("failed", event.path("failed_step").asText(step), event.path("error").asText(event.path("test_detail").asText("")))
    val title = eventType match
      case "repository_inspected" => "결함 저장소 조사"
      case "semantic_retrieval" => "임베딩 기반 파일 후보"
      case "llm_task_completed" => s"LLM Task 완료 · ${stepLabel(step)}"
      case "llm_task_failed" => s"LLM Task 실패 · ${stepLabel(step)}"
      case "llm_response_validation_failed" => s"LLM 응답 검증 실패 · ${stepLabel(step)}"
      case "stage_decision" => s"결정론적 후보 검증 · ${stepLabel(step)}"
      case "symbol_candidate_review" => "심볼 후보 사전 검토"
      case "patch_validation_failed" => "패치 검증 및 보정 실패"
      case "repair_checkpoint_saved" => "정적 검사 통과 패치 체크포인트 저장"
      case "workspace_cleaned" => "결함별 저장소 작업 트리 자동 정리"
      case "workspace_cleanup_failed" => "결함별 작업 트리 자동 정리 실패"
      case "shared_checkout_cleaned" => "공유 기준 checkout 정리"
      case "shared_checkout_cleanup_failed" => "공유 기준 checkout 정리 실패"
      case "docker_container_cleanup" => "SWE-bench 실행 컨테이너 정리"
      case "docker_container_cleanup_failed" => "SWE-bench 실행 컨테이너 정리 실패"
      case "docker_image_cleaned" => "결함별 Docker 이미지 정리"
      case "docker_image_cleanup_failed" => "결함별 Docker 이미지 정리 실패"
      case "docker_image_retained" => "결함별 Docker 이미지 보존"
      case "workflow_failure" => s"워크플로우 실패 · ${stepLabel(event.path("failed_step").asText(""))}"
      case "repair_outcome" => "수리·테스트 최종 결과"
      case other => if other.nonEmpty then other else "기록 이벤트"
    val time = event.path("recorded_at").asText("")
    val summary = eventType match
      case "repository_inspected" => s"${event.path("repository").asText()} @ ${event.path("base_commit").asText()} · Python 파일 ${event.path("python_file_count").asInt()}개"
      case "semantic_retrieval" => s"임베딩 검색 후보 ${event.path("candidates").size()}개"
      case "llm_task_completed" => s"시도 ${event.path("attempt").asInt(1)} · ${rationaleSummary(event.path("rationale"))}"
      case "llm_task_failed" => event.path("error").asText("LLM 호출 실패")
      case "llm_response_validation_failed" => event.path("validation_error").asText("응답 검증 실패")
      case "patch_validation_failed" => event.path("validation_error").asText("패치 검증 실패")
      case "workflow_failure" => s"${failure.label} · ${event.path("error").asText("워크플로우 실패")}"
      case "repair_outcome" => s"${statusLabel(event.path("final_status").asText())} · ${event.path("failure_category_label").asText(statusLabel(event.path("test_status").asText()))}"
      case "repair_checkpoint_saved" => s"변경 경로 ${event.path("changed_path_count").asInt()}개 · 정적 검사 ${event.path("static_check_count").asInt()}개 저장"
      case "workspace_cleaned" => s"Git 작업 트리 ${event.path("removed_worktree_count").asInt()}개 삭제, 패치·LLM 기록·테스트 로그 보존"
      case "workspace_cleanup_failed" => s"정리 실패 ${event.path("failures").size()}건"
      case "shared_checkout_cleaned" | "shared_checkout_cleanup_failed" | "docker_container_cleanup" | "docker_container_cleanup_failed" | "docker_image_cleaned" | "docker_image_cleanup_failed" | "docker_image_retained" => event.path("detail").asText(event.path("error").asText(""))
      case "stage_decision" => event.path("decision_summary").asText("후보를 결정론적으로 검증했습니다.")
      case "symbol_candidate_review" => s"응답 ${event.path("received_count").asInt()}개 · 통과 ${event.path("accepted_count").asInt()}개 · 제외 ${event.path("rejected_count").asInt()}개"
      case _ => ""
    val detail = eventType match
      case "repository_inspected" => renderRepositoryKnowledge(event)
      case "semantic_retrieval" => renderSemanticCandidates(event)
      case "llm_task_completed" => renderLlmKnowledge(event)
      case "llm_task_failed" => renderFailedLlmKnowledge(event)
      case "stage_decision" => s"<h3>검증된 선택</h3>${renderJsonKorean(event.path("validated_candidates"))}<p><b>불확실성:</b> ${escape(event.path("uncertainty").asText("명시되지 않음"))}</p>"
      case "symbol_candidate_review" => s"<h3>통과한 후보</h3>${renderJsonKorean(event.path("accepted_candidates"))}<h3>제외한 후보와 사유</h3>${renderJsonKorean(event.path("rejected_candidates"))}"
      case "repair_outcome" => s"<p><b>근본 원인 설명:</b> ${escape(event.path("root_cause_hypothesis").asText(""))}</p><p><b>테스트:</b> ${escape(event.path("test_detail").asText(""))}</p><p><b>다음 검토:</b> ${escape(event.path("next_action").asText(""))}</p>${renderJsonKorean(event.path("static_checks"))}<p>변경 경로: ${escape(event.path("changed_paths").elements().asScala.map(_.asText()).mkString(", "))}</p>"
      case "workflow_failure" => s"<p><b>실패 분류:</b> ${escape(failure.label)}</p><p><b>권장 확인:</b> ${escape(failure.nextAction)}</p>"
      case "repair_checkpoint_saved" => s"<p>저장 파일: <code>${escape(event.path("checkpoint_artifact").asText())}</code></p>"
      case "llm_response_validation_failed" | "patch_validation_failed" => renderGenericEventDetails(event) + renderFailurePrompt(event)
      case _ => renderGenericEventDetails(event)
    s"<li><section><h2>${escape(title)}</h2><p class='stage-description'>${escape(time)}${if summary.nonEmpty then s" · ${escape(summary)}" else ""}</p>$detail</section></li>"

  private def renderRepositoryKnowledge(event: JsonNode): String =
    val inventoryPath = event.path("file_inventory_artifact").asText("")
    val inventory = readJson(inventoryPath).map(n => renderJsonKorean(n.path("files"))).getOrElse("")
    s"""<p><b>저장소:</b> ${escape(event.path("repository").asText())} · <b>기준 커밋:</b> <code>${escape(event.path("base_commit").asText())}</code></p>
       |<p><b>저장소 경로:</b> <code>${escape(event.path("snapshot_path").asText())}</code></p>
       |<p><b>확장자별 파일 수:</b> ${renderJsonKorean(event.path("extension_counts"))}</p>
       |<details><summary>파일 목록 보기 (${event.path("python_file_count").asInt()}개, 앞부분 ${event.path("sample_paths").size()}개)</summary>$inventory</details>""".stripMargin

  private def renderSemanticCandidates(event: JsonNode): String =
    val cards = event.path("candidates").elements().asScala.map { candidate =>
      s"<li><b>${escape(candidate.path("path").asText())}</b> · 유사도 ${escape(candidate.path("score").asText())}<p>${escape(candidate.path("evidence").asText())}</p></li>"
    }.mkString
    s"<ol>$cards</ol>"

  private def renderLlmKnowledge(event: JsonNode): String =
    val rationale = renderJsonKorean(event.path("rationale"))
    val candidates = renderJsonKorean(event.path("ranked_candidates"))
    val prompt = readText(event.path("prompt_artifact").asText(""))
    val request = readJson(event.path("request_artifact").asText(""))
    val requestBody = request.map(renderPromptComposition).getOrElse("요청 JSON 파일을 찾을 수 없습니다.")
    val exactPrompt = prompt.map(text => s"<details><summary>LLM에 보낸 실제 프롬프트 원문</summary><pre>${escape(text)}</pre></details>").getOrElse("")
    val responsePath = event.path("response_artifact").asText("")
    val originalResponse = readJson(responsePath).map(node => s"<details><summary>원본 LLM 응답 JSON 보기</summary>${renderJsonKorean(node)}<pre>${escape(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node))}</pre></details>").getOrElse("")
    s"""<h3>판단 근거 요약</h3>$rationale
       |${if event.path("ranked_candidates").isArray then s"<h3>LLM 순위 후보 및 근거</h3>$candidates" else ""}
       |<details><summary>프롬프트가 구성된 입력 문맥과 제약 보기</summary>$requestBody</details>
       |$exactPrompt
       |$originalResponse""".stripMargin

  private def renderFailedLlmKnowledge(event: JsonNode): String =
    val requestPath = event.path("request_artifact").asText("")
    val packet = readJson(requestPath)
    val requestBody = packet.map(renderPromptComposition).getOrElse("저장된 요청 패킷을 찾을 수 없습니다.")
    val promptText = packet.map(_.path("prompt").asText("")).filter(_.nonEmpty)
      .map(text => s"<details><summary>외부 LLM에 전달할 실제 프롬프트</summary><pre>${escape(text)}</pre></details>").getOrElse("")
    s"<details><summary>실패한 Task의 프롬프트 구성</summary>$requestBody</details>$promptText"

  private def renderPromptComposition(request: JsonNode): String =
    val actual = if request.has("request") then request.path("request") else request
    val mission = actual.path("mission").asText("")
    val input = actual.path("input")
    val constraints = actual.path("constraints")
    val issue = input.path("issue")
    val repository = input.path("repository")
    val constraintsHtml = if constraints.isArray then renderJsonKorean(constraints) else ""
    s"""<dl><dt>Task 유형</dt><dd>${escape(actual.path("task_type").asText("미기록"))}</dd>
       |<dt>역할</dt><dd>${escape(actual.path("agent").asText("Agentless Task"))}</dd>
       |<dt>요청 목표</dt><dd>${escape(mission)}</dd></dl>
       |<h4>결함 설명</h4>${renderJsonKorean(issue)}
       |${if !repository.isMissingNode then s"<h4>저장소와 후보 문맥</h4>${renderJsonKorean(repository)}" else ""}
       |${if input.has("code_context") then s"<h4>패치에 제공된 전체 코드 문맥</h4>${renderJsonKorean(input.path("code_context"))}" else ""}
       |${if input.has("source_file_tree") then s"<h4>파일 트리</h4>${renderJsonKorean(input.path("source_file_tree"))}" else ""}
       |<h4>지침과 제약</h4>$constraintsHtml
       |<details><summary>요청 데이터 전체(JSON)</summary><pre>${escape(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(actual))}</pre></details>""".stripMargin

  private def renderGenericEventDetails(event: JsonNode): String =
    val fields = Vector("validation_error", "error", "attempts", "request_artifact").filter(event.has)
    fields.map(key => s"<p><b>${escape(fieldLabel(key))}:</b> ${escape(event.path(key).asText())}</p>").mkString

  private def renderFailurePrompt(event: JsonNode): String =
    readJson(event.path("request_artifact").asText("")).map { packet =>
      val request = renderPromptComposition(packet)
      val prompt = packet.path("prompt").asText("")
      s"<details><summary>오류가 발생한 요청의 구성 보기</summary>$request${if prompt.nonEmpty then s"<h4>실제 프롬프트</h4><pre>${escape(prompt)}</pre>" else ""}</details>"
    }.getOrElse("")

  private def renderJsonKorean(node: JsonNode): String =
    if node == null || node.isMissingNode || node.isNull then "<span>기록 없음</span>"
    else if node.isObject then
      val items = node.fields().asScala.map { entry => s"<li><b>${escape(fieldLabel(entry.getKey))}:</b> ${renderJsonKorean(entry.getValue)}</li>" }.mkString
      s"<ul>$items</ul>"
    else if node.isArray then
      val items = node.elements().asScala.map(item => s"<li>${renderJsonKorean(item)}</li>").mkString
      s"<ol>$items</ol>"
    else if node.isTextual then s"<span>${escape(node.asText())}</span>"
    else s"<span>${escape(node.asText())}</span>"

  private def readJson(rawPath: String): Option[JsonNode] =
    try Option.when(rawPath.nonEmpty && Files.isRegularFile(Path.of(rawPath)))(mapper.readTree(Files.readString(Path.of(rawPath), StandardCharsets.UTF_8)))
    catch case _: Exception => None

  private def readText(rawPath: String): Option[String] =
    try Option.when(rawPath.nonEmpty && Files.isRegularFile(Path.of(rawPath)))(Files.readString(Path.of(rawPath), StandardCharsets.UTF_8))
    catch case _: Exception => None

  private def rationaleSummary(rationale: JsonNode): String =
    Vector("summary", "root_cause_hypothesis", "regression_test_rationale").find(key => rationale.path(key).asText("").nonEmpty).map(key => rationale.path(key).asText().take(220)).getOrElse("근거 요약 기록")

  private def stepLabel(step: String): String = step match
    case "localization.files" => "의심 파일 선정"
    case "localization.symbols" => "클래스·함수 선정"
    case "patch.propose" => "패치 생성"
    case "localization.embedding" => "임베딩 검색"
    case other => if other.nonEmpty then other else "워크플로우"

  private def statusLabel(status: String): String = status match
    case "accepted" | "passed" => "성공"
    case "rejected" | "failed" => "실패"
    case "blocked" => "차단·미판정"
    case other => other

  private def fieldLabel(key: String): String = key match
    case "summary" | "decision_summary" => "판단 요약"
    case "uncertainty" => "불확실성"
    case "root_cause_hypothesis" => "근본 원인 가설"
    case "regression_test_rationale" => "회귀 테스트 근거"
    case "patch_explanation" => "패치 설명"
    case "ranked_candidates" | "validated_candidates" | "candidates" => "후보 목록"
    case "accepted_candidates" => "통과 후보"
    case "rejected_candidates" => "제외 후보"
    case "received_count" => "수신 후보 수"
    case "accepted_count" => "통과 후보 수"
    case "rejected_count" => "제외 후보 수"
    case "file_id" => "파일 ID"
    case "path" => "경로"
    case "symbol" => "클래스·함수 심볼"
    case "rank" => "순위"
    case "reason" => "선정 이유"
    case "evidence" => "근거"
    case "source" => "근거 유형"
    case "reference" => "근거 위치"
    case "observation" => "관찰 내용"
    case "mission" => "Task 목표"
    case "task_type" => "Task 종류"
    case "schema_version" => "기록 스키마 버전"
    case "agent" => "담당 역할"
    case "repository" | "repo_id" => "저장소"
    case "base_commit" => "기준 커밋"
    case "issue" => "결함 설명"
    case "description" => "설명"
    case "title" => "제목"
    case "code_context" | "merged_candidate_files" => "제공 코드 문맥"
    case "source_file_tree" => "저장소 파일 트리"
    case "tree" => "파일 트리"
    case "format" => "트리 형식"
    case "file_count" | "visible_file_count" => "파일 수"
    case "truncated" => "잘림 여부"
    case "maximum_candidates" => "최대 후보 수"
    case "code_skeleton" => "코드 구조 요약"
    case "symbols" => "심볼 목록"
    case "retrieval_evidence" => "검색 근거"
    case "file_localization_rank" => "파일 위치 선정 순위"
    case "embedding_rank" => "임베딩 순위"
    case "embedding_score" | "score" => "유사도 점수"
    case "constraints" => "지침·제약"
    case "python_file_count" => "Python 파일 수"
    case "sample_paths" => "파일 경로 예시"
    case "extension_counts" => "확장자별 수"
    case "final_status" => "최종 판정"
    case "test_status" => "테스트 판정"
    case "test_detail" => "테스트 설명"
    case "static_checks" => "정적 검사 결과"
    case "changed_paths" => "변경 경로"
    case "status" => "상태"
    case "name" => "검사 이름"
    case "detail" => "상세"
    case "attempt" | "attempts" => "시도 횟수"
    case "validation_error" => "검증 오류"
    case "error" => "오류"
    case "request_artifact" => "요청 파일"
    case "response_artifact" => "응답 파일"
    case "prompt_artifact" => "프롬프트 파일"
    case "file_inventory_artifact" => "저장소 파일 목록"
    case "recorded_at" => "기록 시각"
    case other => other.replace('_', ' ')

  private def html(exchange: HttpExchange, value: String): Unit = send(exchange, 200, value, "text/html; charset=utf-8")

  private def send(exchange: HttpExchange, status: Int, value: String, contentType: String = "text/plain; charset=utf-8"): Unit =
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.sendResponseHeaders(status, bytes.length)
    exchange.getResponseBody.write(bytes)

  private def escape(value: String): String =
    Option(value).getOrElse("").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;").replace("'", "&#39;")

  private def loadTasks(): Vector[DatasetTask] =
    require(Files.isRegularFile(tasksFile), s"SWE-Bench dataset file not found: $tasksFile")
    val reader = Files.newBufferedReader(tasksFile, StandardCharsets.UTF_8)
    try
      Iterator.continually(reader.readLine()).takeWhile(_ != null).filter(_.trim.nonEmpty).map { line =>
        val json = mapper.readTree(line)
        DatasetTask(
          json.path("instance_id").asText(""),
          json.path("repo").asText(""),
          json.path("base_commit").asText(""),
          json.path("problem_statement").asText(""),
          "princeton-nlp/SWE-bench_Lite"
        )
      }.filter(task => task.taskId.nonEmpty && task.repository.nonEmpty && task.baseCommit.nonEmpty && task.problem.nonEmpty).toVector
    finally reader.close()

object LocalWebApp:
  val workflowStages: Vector[(String, String, String, String)] = Vector(
    ("workflow.startup", "실행 준비", "", "로컬 LLM 설정과 워크플로우 실행기를 초기화합니다."),
    ("task.validate", "태스크 검증", "", "선택한 SWE-bench 결함 설명과 기준 커밋을 확인합니다."),
    ("repository.prepare", "기준 저장소 준비", "", "지정된 커밋을 저장소 캐시에서 격리된 기준 작업공간으로 준비합니다."),
    ("repository.inspect", "저장소 파일 조사", "", "기준 커밋의 Python 소스 파일 목록과 파일 트리를 만듭니다."),
    ("localization.files", "파일 위치 찾기", "llm", "결함 설명과 파일 트리만으로 수정 의심 파일을 순위화합니다."),
    ("localization.validate.files", "파일 후보 검증", "", "LLM이 반환한 경로가 저장소 파일 목록에 존재하는지 검사합니다."),
    ("localization.embedding", "로컬 임베딩 검색", "embedding", "Ollama 임베딩으로 이슈와 코드 청크의 유사도를 계산합니다."),
    ("localization.symbols", "심볼 위치 찾기", "llm", "파일 후보 안에서 관련 클래스나 함수를 근거와 함께 선택합니다."),
    ("localization.validate.symbols", "심볼 후보 사전 검토·검증", "", "응답 후보를 개별 검토해 제공된 경로·심볼과 일치하는 후보만 검증 및 선택합니다."),
    ("work_order.create", "작업 범위 생성", "", "검증된 위치를 바탕으로 수정 허용 경로와 필수 검사를 정합니다."),
    ("developer.workspace", "개발 작업공간 준비", "", "기준 커밋에서 패치 적용용 Git worktree를 만듭니다."),
    ("developer.context", "수정 문맥 구성", "", "허용된 파일의 내용을 패치 생성 요청에 포함합니다."),
    ("patch.propose", "패치 제안", "llm", "근본 원인 설명과 제한된 unified diff를 요청합니다."),
    ("patch.apply", "패치 범위 확인 및 적용", "", "변경 경로가 WorkOrder 범위 안인지 확인하고 diff를 적용합니다."),
    ("patch.static_verify", "정적 검사", "", "diff 공백 오류와 변경 Python 파일의 AST 구문을 검사합니다."),
    ("swebench.evaluate", "SWE-bench 격리 테스트", "", "SWE-bench Docker harness에서 해당 태스크의 회귀 테스트를 실행합니다."),
    ("maintainer.decide", "최종 판정", "", "패치 범위, 정적 검사, SWE-bench 결과를 모아 수락 여부를 정합니다.")
  )
