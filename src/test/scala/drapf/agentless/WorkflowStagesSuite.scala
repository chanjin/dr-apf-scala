package drapf.agentless

import RuntimePorts.*
import RepairPipeline.*
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.json.JsonMapper
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

class WorkflowStagesSuite extends munit.FunSuite:
  private val mapper = JsonMapper.builder().build()

  private class FakeRepository(files: Map[String, String]) extends RepositoryPort:
    val root: Path = Path.of("/fake/repository")
    def prepare(task: TaskSpec, cacheRoot: Path, workspaceRoot: Path): Path = root
    def inspect(root: Path, suffixes: Set[String], maxFiles: Int): RepositorySnapshot = RepositorySnapshot(root, files.keys.toVector.sorted)
    def read(root: Path, relativePath: String, maxBytes: Long): String = files.getOrElse(relativePath, throw java.io.FileNotFoundException(relativePath))

  private class QueueModel(responses: Vector[JsonNode]) extends ChatModel:
    private var index = 0
    val requests = scala.collection.mutable.ArrayBuffer.empty[JsonNode]
    def complete(request: JsonNode, schema: Option[JsonNode]): JsonNode =
      requests += request.deepCopy[JsonNode]()
      val value = responses(index)
      index += 1
      value

  private val fakeEmbedder = new Embedder:
    def embed(texts: Vector[String], role: String): Vector[Vector[Double]] = texts.map(_ => Vector(1.0, 0.0))

  private def fileResponse(fileId: String): JsonNode = mapper.readTree(
    s"""{"candidates":[{"file_id":"$fileId","rank":1,"reason":"The issue points to this implementation."}],"summary":"Likely file found.","uncertainty":"Low"}"""
  )

  private def symbolResponse(path: String, symbol: String): JsonNode = mapper.readTree(
    s"""{"candidates":[{"path":"$path","symbol":"$symbol","rank":1,"reason":"The declaration matches the reported behavior.","evidence":[{"source":"symbol","reference":"$symbol","observation":"This implementation owns the behavior."}]}],"summary":"Likely symbol found.","uncertainty":"Low"}"""
  )

  private def makeRunner(root: Path, files: Map[String, String], model: ChatModel, stages: scala.collection.mutable.Buffer[(String, String, String)], artifacts: scala.collection.mutable.Buffer[LlmArtifact] = scala.collection.mutable.ArrayBuffer.empty[LlmArtifact]): LocalizationRunner =
    new LocalizationRunner(
      new FakeRepository(files), model, fakeEmbedder,
      root.resolve("cache"), root.resolve("workspaces"),
      onStage = (id, status, detail) => stages += ((id, status, detail)),
      onLlmArtifact = artifact => artifacts += artifact
    )

  test("validates task, file candidates, symbols, and creates a bounded WorkOrder"):
    val temp = Files.createTempDirectory("agentless-localization-test")
    val events = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val artifacts = scala.collection.mutable.ArrayBuffer.empty[LlmArtifact]
    val path = "pkg/module.py"
    val runner = makeRunner(temp, Map(path -> "def repair():\n    return False\n"), new QueueModel(Vector(fileResponse("F000001"), symbolResponse(path, "repair"))), events, artifacts)
    val result = runner.run(TaskSpec("sample-1", "owner/repo", "0123456789abcdef", "repair returns an incorrect value"))
    assertEquals(result.report.candidates.head.path, path)
    assertEquals(result.report.candidates.head.symbol, Some("repair"))
    assertEquals(result.workOrder.allowedPaths, Vector(path))
    assert(events.exists(e => e._1 == "localization.files" && e._2 == "completed"))
    assert(events.exists(e => e._1 == "localization.symbols" && e._2 == "completed"))
    assert(events.exists(e => e._1 == "work_order.create" && e._2 == "completed"))
    assertEquals(artifacts.map(_.stepId).toVector, Vector("localization.files", "localization.symbols"))
    assert(artifacts.forall(a => Files.isRegularFile(a.promptPath) && a.responsePath.exists(Files.isRegularFile(_))))
    deleteTree(temp)

  test("rejects a file candidate outside the repository snapshot and marks the failing stage"):
    val temp = Files.createTempDirectory("agentless-bad-file-test")
    val events = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val runner = makeRunner(temp, Map("pkg/module.py" -> "def repair():\n    pass\n"), new QueueModel(Vector(fileResponse("F999999"))), events)
    val error = intercept[IllegalArgumentException] {
      runner.run(TaskSpec("sample-2", "owner/repo", "0123456789abcdef", "find the bug"))
    }
    assert(events.exists(e => e._1 == "localization.validate.files" && e._2 == "failed"))
    assert(error.getMessage.contains("F000001=pkg/module.py"))
    val packet = mapper.readTree(Files.readString(temp.resolve("workspaces/sample-2/manual-llm/localization_request.json")))
    assert(packet.path("prompt").asText().contains("PREVIOUS RESPONSE VALIDATION ERROR"))
    assertEquals(packet.path("previous_response").path("candidates").get(0).path("file_id").asText(), "F999999")
    deleteTree(temp)

  test("accepts a corrected manual response after rejecting an unknown file ID"):
    val temp = Files.createTempDirectory("agentless-manual-correction-test")
    val events = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val path = "pkg/module.py"
    val runner = makeRunner(temp, Map(path -> "def repair():\n    pass\n"), new QueueModel(Vector(fileResponse("F999999"), symbolResponse(path, "repair"))), events)
    intercept[IllegalArgumentException] {
      runner.run(TaskSpec("sample-manual", "owner/repo", "0123456789abcdef", "find the bug"))
    }
    val responsePath = temp.resolve("workspaces/sample-manual/manual-llm/localization_response.json")
    Files.writeString(responsePath, mapper.writeValueAsString(fileResponse("F000001")))
    val recovered = runner.run(TaskSpec("sample-manual", "owner/repo", "0123456789abcdef", "find the bug"), Some(responsePath))
    assertEquals(recovered.report.candidates.head.symbol, Some("repair"))
    deleteTree(temp)

  test("rejects a symbol absent from the supplied declaration outline"):
    val temp = Files.createTempDirectory("agentless-bad-symbol-test")
    val events = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val path = "pkg/module.py"
    val runner = makeRunner(temp, Map(path -> "def repair():\n    pass\n"), new QueueModel(Vector(fileResponse("F000001"), symbolResponse(path, "invented"))), events)
    intercept[IllegalArgumentException] {
      runner.run(TaskSpec("sample-3", "owner/repo", "0123456789abcdef", "find the bug"))
    }
    assert(events.exists(e => e._1 == "localization.validate.symbols" && e._2 == "failed"))
    deleteTree(temp)

  test("records the failing LLM stage and writes a manual recovery packet"):
    val temp = Files.createTempDirectory("agentless-llm-failure-test")
    val events = scala.collection.mutable.ArrayBuffer.empty[(String, String, String)]
    val brokenModel = new ChatModel:
      def complete(request: JsonNode, schema: Option[JsonNode]): JsonNode = throw IllegalArgumentException("invalid model JSON")
    val runner = makeRunner(temp, Map("pkg/module.py" -> "def repair():\n    pass\n"), brokenModel, events)
    intercept[RuntimeException] {
      runner.run(TaskSpec("sample-llm-fail", "owner/repo", "0123456789abcdef", "find the bug"))
    }
    assert(events.exists(e => e._1 == "localization.files" && e._2 == "failed"))
    val packet = mapper.readTree(Files.readString(temp.resolve("workspaces/sample-llm-fail/manual-llm/localization_request.json")))
    assertEquals(packet.path("step_id").asText(), "localization.files")
    assert(packet.path("response_schema").isObject)
    assert(packet.path("prompt").asText().contains("REQUEST JSON"))
    assert(packet.path("prompt").asText().contains("RESPONSE JSON SCHEMA"))
    deleteTree(temp)

  test("applies an in-scope patch, runs static checks, and records the test verdict"):
    val temp = Files.createTempDirectory("agentless-repair-test")
    val base = temp.resolve("base")
    Files.createDirectories(base)
    Files.writeString(base.resolve("sample.py"), "def value():\n    a = 1\n    b = 2\n    c = 3\n    d = 4\n    e = 5\n    return 1\n", StandardCharsets.UTF_8)
    git(base, "init")
    git(base, "config", "user.email", "tests@example.invalid")
    git(base, "config", "user.name", "Workflow test")
    git(base, "add", "sample.py")
    git(base, "commit", "-m", "base")
    val commit = git(base, "rev-parse", "HEAD").trim
    val task = TaskSpec("sample-4", "owner/repo", commit, "value should return two")
    val snapshot = RepositorySnapshot(base, Vector("sample.py"))
    val report = LocalizationReport(Vector(LocalizationCandidate("sample.py", 1, "The function is relevant.", symbol = Some("value"))), "found", "low")
    val workOrder = WorkOrder("sample-4-work-order", Vector("sample.py"), Vector("git diff --check"), Vector.empty)
    val localized = LocalizationRun(task, base, snapshot, report, workOrder)
    val diff = """diff --git a/sample.py b/sample.py
--- a/sample.py
+++ b/sample.py
@@ -97,11 +97,11 @@
 def value():
     a = 1
     b = 2
     c = 3
     d = 4
     e = 5
-    return 1
+    return 2
"""
    val patchResponse = mapper.createObjectNode()
    patchResponse.put("root_cause_hypothesis", "The function returns the wrong constant.")
    patchResponse.put("unified_diff", diff)
    patchResponse.put("regression_test_rationale", "Assert the corrected value.")
    patchResponse.put("uncertainty", "low")
    val invalidPatchResponse = patchResponse.deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    invalidPatchResponse.put("unified_diff", diff.replace("-    return 1", "-    return 0"))
    val model = new QueueModel(Vector(invalidPatchResponse, invalidPatchResponse, patchResponse))
    val evaluator = (_: String, _: String, _: String, _: Path) => TestResult("passed", Some(true), "fake harness pass")
    val result = RepairPipeline.run(localized, model, temp.resolve("runs"), task.dataset, testEvaluator = evaluator)
    assertEquals(result.finalStatus, "accepted")
    assertEquals(result.testResult.status, "passed")
    assertEquals(model.requests.size, 3)
    assert(model.requests(1).path("input").path("patch_validation_feedback").path("validation_error").asText().contains("Actual source excerpt"))
    assert(model.requests(2).path("input").path("patch_validation_feedback").has("validation_error"))
    assert(result.staticChecks.forall(_.status == "passed"))
    assert(Files.readString(result.developerWorkspace.resolve("sample.py")).contains("return 2"))
    val fuzzyPatchResponse = patchResponse.deepCopy[com.fasterxml.jackson.databind.node.ObjectNode]()
    fuzzyPatchResponse.put("unified_diff", diff.replace(" def value():", " def stale_name():"))
    val fuzzyModel = new QueueModel(Vector(fuzzyPatchResponse))
    val fuzzyResult = RepairPipeline.run(localized, fuzzyModel, temp.resolve("runs"), task.dataset, testEvaluator = evaluator)
    assertEquals(fuzzyResult.finalStatus, "accepted")
    assertEquals(fuzzyModel.requests.size, 1)
    assert(Files.readString(fuzzyResult.developerWorkspace.resolve("sample.py")).contains("return 2"))
    deleteTree(result.developerWorkspace) // simulate an interrupted run that left stale Git worktree metadata
    val relativeBase = Path.of("").toAbsolutePath.normalize().relativize(base.toAbsolutePath.normalize())
    val localizedWithRelativeBase = localized.copy(baseRepository = relativeBase)
    val retried = RepairPipeline.run(localizedWithRelativeBase, new QueueModel(Vector(patchResponse)), temp.resolve("runs"), task.dataset, testEvaluator = evaluator)
    assertEquals(retried.finalStatus, "accepted")
    assert(Files.readString(retried.developerWorkspace.resolve("sample.py")).contains("return 2"))
    deleteTree(temp)

  test("shares one base checkout per repository commit and rehydrates blocked test workspaces"):
    val temp = Files.createTempDirectory("agentless-shared-checkout-test")
    val origin = temp.resolve("origin")
    Files.createDirectories(origin)
    Files.writeString(origin.resolve("sample.py"), "def value():\n    return 1\n", StandardCharsets.UTF_8)
    git(origin, "init")
    git(origin, "config", "user.email", "tests@example.invalid")
    git(origin, "config", "user.name", "Workflow test")
    git(origin, "add", "sample.py")
    git(origin, "commit", "-m", "base")
    val commit = git(origin, "rev-parse", "HEAD").trim
    val cache = temp.resolve("repo-cache")
    Files.createDirectories(cache)
    val mirror = cache.resolve("owner__repo.git")
    git(temp, "clone", "--bare", origin.toString, mirror.toString)
    val workspaces = temp.resolve("workspaces")
    val first = TaskSpec("sample-shared-1", "owner/repo", commit, "return two")
    val second = first.copy(taskId = "sample-shared-2")
    val adapter = new GitRepositoryAdapter
    val firstBase = adapter.prepare(first, cache, workspaces)
    val secondBase = adapter.prepare(second, cache, workspaces)
    assertEquals(firstBase, secondBase)

    val report = LocalizationReport(Vector(LocalizationCandidate("sample.py", 1, "target file", symbol = Some("value"))), "found", "low")
    val order = WorkOrder("sample-shared-work-order", Vector("sample.py"), Vector("git diff --check"), Vector.empty)
    val localized = LocalizationRun(first, firstBase, RepositorySnapshot(firstBase, Vector("sample.py")), report, order)
    val patch = """diff --git a/sample.py b/sample.py
--- a/sample.py
+++ b/sample.py
@@ -1,2 +1,2 @@
 def value():
-    return 1
+    return 2
"""
    val response = mapper.createObjectNode()
    response.put("root_cause_hypothesis", "Wrong return value.")
    response.put("unified_diff", patch)
    response.put("regression_test_rationale", "Assert the corrected return value.")
    response.put("uncertainty", "low")
    val blocked = (_: String, _: String, _: String, _: Path) => TestResult("blocked", None, "SWE-bench CLI is missing")
    val pending = RepairPipeline.run(localized, new QueueModel(Vector(response)), workspaces, first.dataset, testEvaluator = blocked)
    assertEquals(pending.finalStatus, "blocked")
    val taskWorkspace = WorkspaceCleanup.TaskWorkspace(first.taskId, first.repository, first.baseCommit)
    val removed = WorkspaceCleanup.clean(cache, workspaces, Vector(taskWorkspace))
    assert(removed.removed.exists(_.path == pending.developerWorkspace), clue(s"removed=${removed.removed}; failures=${removed.failures}; skipped=${removed.skipped}; developer=${pending.developerWorkspace}"))
    assert(RepairPipeline.canResumeEvaluation(first, workspaces))

    val passed = (_: String, _: String, _: String, _: Path) => TestResult("passed", Some(true), "test pass")
    val resumed = RepairPipeline.resumeEvaluation(first, cache, workspaces, testEvaluator = passed)
    assertEquals(resumed.finalStatus, "accepted")
    assert(Files.readString(resumed.developerWorkspace.resolve("sample.py")).contains("return 2"))

    val shared = WorkspaceCleanup.previewSharedBases(cache, workspaces, Vector(taskWorkspace, WorkspaceCleanup.TaskWorkspace(second.taskId, second.repository, second.baseCommit)))
    assertEquals(shared.candidates.size, 1)
    val sharedRemoved = WorkspaceCleanup.cleanSharedBases(cache, workspaces, Vector(taskWorkspace, WorkspaceCleanup.TaskWorkspace(second.taskId, second.repository, second.baseCommit)))
    assertEquals(sharedRemoved.removed.size, 1)
    assert(Files.isDirectory(mirror))
    WorkspaceCleanup.clean(cache, workspaces, Vector(taskWorkspace))
    deleteTree(temp)

  test("normalizes old hunk positions after added lines before deletions"):
    val temp = Files.createTempDirectory("agentless-hunk-offset-test")
    val base = temp.resolve("base")
    Files.createDirectories(base)
    val original = "a\nb\nc\nd\ne\n"
    Files.writeString(base.resolve("sample.py"), original, StandardCharsets.UTF_8)
    git(base, "init")
    git(base, "config", "user.email", "tests@example.invalid")
    git(base, "config", "user.name", "Workflow test")
    git(base, "add", "sample.py")
    git(base, "commit", "-m", "base")
    val commit = git(base, "rev-parse", "HEAD").trim
    val task = TaskSpec("sample-hunk-offset", "owner/repo", commit, "replace e after adding lines")
    val snapshot = RepositorySnapshot(base, Vector("sample.py"))
    val report = LocalizationReport(Vector(LocalizationCandidate("sample.py", 1, "target file", symbol = Some("value"))), "found", "low")
    val workOrder = WorkOrder("sample-hunk-offset-work-order", Vector("sample.py"), Vector("git diff --check"), Vector.empty)
    val localized = LocalizationRun(task, base, snapshot, report, workOrder)
    val additions = (1 to 10).map(i => s"+inserted-$i").mkString("\n")
    val diff = s"""diff --git a/sample.py b/sample.py
index 2c9a1c1..b81d0e8 100644
--- a/sample.py
+++ b/sample.py
@@ -1,5 +1,15 @@
$additions
 a
 b
 c
 d
-e
+E
"""
    val patchResponse = mapper.createObjectNode()
    patchResponse.put("root_cause_hypothesis", "The final line needs correction.")
    patchResponse.put("unified_diff", diff)
    patchResponse.put("regression_test_rationale", "Exercise the changed final line.")
    patchResponse.put("uncertainty", "low")
    val evaluator = (_: String, _: String, _: String, _: Path) => TestResult("passed", Some(true), "fake harness pass")
    val result = RepairPipeline.run(localized, new QueueModel(Vector(patchResponse)), temp.resolve("runs"), task.dataset, testEvaluator = evaluator)
    assertEquals(result.finalStatus, "accepted")
    val repaired = Files.readString(result.developerWorkspace.resolve("sample.py"))
    assert(repaired.startsWith((1 to 10).map(i => s"inserted-$i").mkString("\n") + "\n"))
    assert(repaired.endsWith("E\n"))
    deleteTree(temp)

  test("recovers an insertion-only hunk from a unique following source anchor"):
    val temp = Files.createTempDirectory("agentless-insertion-anchor-test")
    val base = temp.resolve("base")
    Files.createDirectories(base)
    Files.writeString(base.resolve("sample.py"), "before = 1\nanchor = 2\nafter = 3\n", StandardCharsets.UTF_8)
    git(base, "init")
    git(base, "config", "user.email", "tests@example.invalid")
    git(base, "config", "user.name", "Workflow test")
    git(base, "add", "sample.py")
    git(base, "commit", "-m", "base")
    val commit = git(base, "rev-parse", "HEAD").trim
    val task = TaskSpec("sample-insertion-anchor", "owner/repo", commit, "insert a test case")
    val snapshot = RepositorySnapshot(base, Vector("sample.py"))
    val report = LocalizationReport(Vector(LocalizationCandidate("sample.py", 1, "target file", symbol = Some("value"))), "found", "low")
    val workOrder = WorkOrder("sample-insertion-anchor-work-order", Vector("sample.py"), Vector("git diff --check"), Vector.empty)
    val localized = LocalizationRun(task, base, snapshot, report, workOrder)
    val diff = """diff --git a/sample.py b/sample.py
--- a/sample.py
+++ b/sample.py
@@ -47,4 +47,6 @@
 stale context one
 stale context two
+inserted_one = 1
+inserted_two = 2
 anchor = 2
""".replace("+inserted_one = 1", "+inserted_one = 1\n+" + "   ")
    val patchResponse = mapper.createObjectNode()
    patchResponse.put("root_cause_hypothesis", "Add the regression case before the anchor.")
    patchResponse.put("unified_diff", diff)
    patchResponse.put("regression_test_rationale", "Exercise the new case.")
    patchResponse.put("uncertainty", "low")
    val evaluator = (_: String, _: String, _: String, _: Path) => TestResult("passed", Some(true), "fake harness pass")
    val result = RepairPipeline.run(localized, new QueueModel(Vector(patchResponse)), temp.resolve("runs"), task.dataset, testEvaluator = evaluator)
    assertEquals(result.finalStatus, "accepted")
    assertEquals(Files.readString(result.developerWorkspace.resolve("sample.py")), "before = 1\ninserted_one = 1\n\ninserted_two = 2\nanchor = 2\nafter = 3\n")
    assertEquals(git(result.developerWorkspace, "diff", "--check"), "")
    deleteTree(temp)

  test("workflow progress has a short description for every stage and marks LLM tasks"):
    assert(LocalWebApp.workflowStages.forall(_._4.nonEmpty))
    assert(LocalWebApp.workflowStages.exists(_._3 == "llm"))
    assert(LocalWebApp.workflowStages.exists(_._3 == "embedding"))

  private def git(cwd: Path, args: String*): String =
    val command = new ProcessBuilder((Vector("git") ++ args)*).directory(cwd.toFile).redirectErrorStream(true).start()
    val output = new String(command.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    val code = command.waitFor()
    assertEquals(code, 0, output)
    output

  private def deleteTree(root: Path): Unit =
    if Files.exists(root) then
      val stream = Files.walk(root)
      try stream.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists(_))
      finally stream.close()
