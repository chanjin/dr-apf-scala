package drapf.agentless

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import java.time.Duration
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.ObjectNode

/** Side-effect boundaries used by the single-task runner. */
object RuntimePorts:
  final case class TaskSpec(taskId: String, repository: String, baseCommit: String, problem: String, dataset: String = "princeton-nlp/SWE-bench_Lite")
  final case class RepositorySnapshot(root: Path, files: Vector[String])
  final case class LocalizationCandidate(path: String, rank: Int, reason: String, embeddingScore: Option[Double] = None, evidence: Option[String] = None, symbol: Option[String] = None)
  final case class LocalizationReport(candidates: Vector[LocalizationCandidate], summary: String, uncertainty: String)
  final case class WorkOrder(id: String, allowedPaths: Vector[String], requiredChecks: Vector[String], prohibitedChanges: Vector[String])
  final case class LocalizationRun(task: TaskSpec, baseRepository: Path, snapshot: RepositorySnapshot, report: LocalizationReport, workOrder: WorkOrder)
  final case class LlmArtifact(stepId: String, promptPath: Path, responsePath: Option[Path], knowledgePath: Option[Path] = None)

  trait RepositoryPort:
    def prepare(task: TaskSpec, cacheRoot: Path, workspaceRoot: Path): Path
    def inspect(root: Path, suffixes: Set[String], maxFiles: Int): RepositorySnapshot
    def read(root: Path, relativePath: String, maxBytes: Long): String

  trait ChatModel:
    def complete(request: JsonNode, schema: Option[JsonNode] = None): JsonNode

  trait Embedder:
    def embed(texts: Vector[String], role: String): Vector[Vector[Double]]

  private object GitRepositoryAdapter:
    private val locks = new java.util.concurrent.ConcurrentHashMap[String, Object]()
    def withRepositoryLock[A](key: String)(operation: => A): A =
      val lock = locks.computeIfAbsent(key, _ => new Object())
      lock.synchronized(operation)

  // Local Ollama models are often configured on small machines. Serializing calls
  // avoids overloading the model when UI runs and batches overlap.
  private val ollamaRequestGate = new java.util.concurrent.Semaphore(1, true)

  /** Git worktree adapter: clones/fetches into a bare cache and pins runs to the requested commit. */
  final class GitRepositoryAdapter extends RepositoryPort:
    private val safePart = "[A-Za-z0-9_.-]+".r

    def prepare(task: TaskSpec, cacheRoot: Path, workspaceRoot: Path): Path =
      val repo = task.repository.stripSuffix(".git")
      val parts = repo.split("/", -1)
      require(parts.length == 2 && parts.forall(p => safePart.matches(p)), s"Invalid repository id: $repo")
      require(safePart.matches(task.taskId), "Invalid task id")
      require(task.baseCommit.matches("[0-9a-fA-F]{7,64}"), "Invalid base commit")
      val cache = cacheRoot.resolve(s"${parts(0)}__${parts(1)}.git")
      GitRepositoryAdapter.withRepositoryLock(cache.toAbsolutePath.normalize().toString) {
        Files.createDirectories(cacheRoot)
        val base = WorkspaceCleanup.sharedBasePath(workspaceRoot, WorkspaceCleanup.TaskWorkspace(task.taskId, task.repository, task.baseCommit))
        Files.createDirectories(base.getParent)
        if !Files.exists(cache) then git(Vector("clone", "--quiet", "--filter=blob:none", "--bare", s"https://github.com/$repo.git", cache.toString))
        else require(git(Vector("rev-parse", "--is-bare-repository"), Some(cache)).trim == "true", s"Not a bare repository: $cache")
        if gitResult(Vector("cat-file", "-e", s"${task.baseCommit}^{commit}"), Some(cache)) != 0 then
          git(Vector("fetch", "--quiet", "--filter=blob:none", "origin", task.baseCommit), Some(cache))
        require(gitResult(Vector("cat-file", "-e", s"${task.baseCommit}^{commit}"), Some(cache)) == 0, s"Commit unavailable: ${task.baseCommit}")
        if !Files.exists(base, java.nio.file.LinkOption.NOFOLLOW_LINKS) then
          git(Vector("--git-dir", cache.toString, "worktree", "prune", "--expire", "now"))
          git(Vector("--git-dir", cache.toString, "worktree", "add", "--quiet", "--detach", base.toString, task.baseCommit))
        else
          require(!Files.isSymbolicLink(base) && Files.isDirectory(base) && Files.exists(base.resolve(".git")), s"Shared checkout path is not a Git worktree: $base")
          val common = Path.of(git(Vector("rev-parse", "--path-format=absolute", "--git-common-dir"), Some(base)).trim).toRealPath()
          require(common == cache.toRealPath(), s"Shared checkout belongs to a different Git mirror: $base")
          if git(Vector("rev-parse", "HEAD"), Some(base)).trim != task.baseCommit then
            git(Vector("reset", "--hard", task.baseCommit), Some(base))
            git(Vector("clean", "-fdx"), Some(base))
        base
      }

    def inspect(root: Path, suffixes: Set[String], maxFiles: Int): RepositorySnapshot =
      val base = root.toRealPath()
      val ignored = Set(".git", ".hg", ".svn", ".venv", "venv", "__pycache__", "node_modules", "dist", "build", ".tox")
      val stream = Files.walk(base)
      try
        val paths = stream.iterator().asScala
          .filter(p => Files.isRegularFile(p) && !Files.isSymbolicLink(p))
          .filter(p => !base.relativize(p).iterator().asScala.exists(x => ignored(x.toString)))
          .filter { p =>
            val name = p.getFileName.toString
            val dot = name.lastIndexOf('.')
            dot >= 0 && suffixes(name.substring(dot).toLowerCase)
          }
          .map(p => base.relativize(p).toString.replace('\\', '/')).toVector.sorted
        require(paths.size <= maxFiles, s"Repository exceeds maxFiles=$maxFiles")
        RepositorySnapshot(base, paths)
      finally stream.close()

    def read(root: Path, relativePath: String, maxBytes: Long): String =
      val rel = Path.of(relativePath)
      require(!rel.isAbsolute && !rel.iterator().asScala.exists(_.toString == ".."), "Repository path traversal rejected")
      val base = root.toRealPath()
      val target = base.resolve(rel).normalize()
      require(target.startsWith(base) && !Files.isSymbolicLink(target), "Repository path escapes root or is a symlink")
      require(Files.isRegularFile(target) && Files.size(target) <= maxBytes, "File missing or exceeds size limit")
      Files.readString(target, StandardCharsets.UTF_8)

    private def git(args: Vector[String], cwd: Option[Path] = None): String =
      val p = new ProcessBuilder((Vector("git") ++ args)*).redirectErrorStream(true)
      cwd.foreach(path => p.directory(path.toFile))
      val process = p.start()
      val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      val code = process.waitFor()
      if code != 0 then throw RuntimeException(s"git ${args.headOption.getOrElse("")}: ${output.takeRight(2000)}")
      output

    private def gitResult(args: Vector[String], cwd: Option[Path] = None): Int =
      val p = new ProcessBuilder((Vector("git") ++ args)*).redirectErrorStream(true)
      cwd.foreach(path => p.directory(path.toFile))
      val process = p.start()
      process.getInputStream.transferTo(java.io.OutputStream.nullOutputStream())
      process.waitFor()

  /** Ollama-compatible /api/chat and /api/embed HTTP adapters. */
  final class OllamaClient(
      baseUrl: URI = URI.create(sys.env.getOrElse("APF_AJD_LLM_BASE_URL", "http://localhost:11434")),
      model: String = sys.env.getOrElse("APF_AJD_LLM_MODEL", "gemma4:e4b"),
      timeout: Duration = Duration.ofSeconds(
        sys.env.get("APF_AJD_LLM_TIMEOUT_SECONDS").flatMap(_.toLongOption).filter(_ > 0).getOrElse(900L)
      ),
      temperature: Double = 0.0,
      contextLength: Int = 32768
  ) extends ChatModel with Embedder:
    require(contextLength >= 1024, "context length must be at least 1024")
    private val mapper = JsonMapper.builder().build()
    private val http = HttpClient.newBuilder().connectTimeout(timeout).build()
    private val root = baseUrl.toString.stripSuffix("/")

    def complete(request: JsonNode, schema: Option[JsonNode] = None): JsonNode =
      val payload = mapper.createObjectNode()
      payload.put("model", model)
      payload.put("stream", false)
      val options = payload.putObject("options"); options.put("temperature", temperature); options.put("num_ctx", contextLength)
      val messages = payload.putArray("messages")
      messages.addObject().put("role", "system").put("content", "Return exactly one JSON object that conforms to the requested output schema.")
      val user = messages.addObject().put("role", "user").put("content", mapper.writeValueAsString(request))
      schema.foreach { s =>
        payload.set[JsonNode]("format", s)
        messages.get(0).asInstanceOf[ObjectNode].put("content", "Return JSON matching this schema: " + mapper.writeValueAsString(s))
      }
      val response = post(s"$root/api/chat", payload)
      val content = response.path("message").path("content").asText("")
      require(content.nonEmpty, "Ollama returned an empty chat response")
      val parsed = try mapper.readTree(content)
      catch
        case error: com.fasterxml.jackson.core.JsonProcessingException =>
          val excerpt = content.take(180).replaceAll("\\s+", " ")
          throw IllegalArgumentException(s"Ollama /api/chat returned malformed JSON content (${content.length} chars): $excerpt", error)
      require(parsed != null && parsed.isObject, "LLM response must be a JSON object")
      parsed

    def embed(texts: Vector[String], role: String): Vector[Vector[Double]] =
      if texts.isEmpty then return Vector.empty
      val modelName = sys.env.getOrElse("APF_AJD_EMBEDDING_MODEL", "embeddinggemma:300m")
      val prefix = sys.env.getOrElse("APF_AJD_EMBEDDING_PREFIX_MODE", "embeddinggemma").toLowerCase
      val formatted = texts.map { text =>
        if prefix == "none" || prefix == "off" || prefix.isEmpty then text
        else if role == "query" then s"task: code retrieval | query: $text"
        else
          val split = text.split("\n", 2)
          s"title: ${if split.length == 2 then split(0) else "none"} | text: ${if split.length == 2 then split(1) else text}"
      }
      val body = mapper.createObjectNode(); body.put("model", modelName); body.put("truncate", true)
      val input = body.putArray("input"); formatted.foreach(input.add)
      val vectors = post(s"$root/api/embed", body).path("embeddings")
      require(vectors.isArray && vectors.size == texts.size, "Unexpected embedding count")
      val result = vectors.elements().asScala.map(v => v.elements().asScala.map(_.asDouble()).toVector).toVector
      require(result.nonEmpty && result.forall(_.size == result.head.size), "Invalid embedding dimensions")
      result

    private def post(url: String, payload: JsonNode): JsonNode =
      val requestBody = mapper.writeValueAsString(payload)
      val requestBytes = requestBody.getBytes(StandardCharsets.UTF_8).length
      val request = HttpRequest.newBuilder(URI.create(url)).timeout(timeout)
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(requestBody)).build()
      ollamaRequestGate.acquire()
      try
        val response = http.send(request, HttpResponse.BodyHandlers.ofString())
        require(response.statusCode() >= 200 && response.statusCode() < 300,
          s"Ollama HTTP ${response.statusCode()}: ${response.body().takeRight(1200)}")
        mapper.readTree(response.body())
      catch
        case error: java.net.http.HttpTimeoutException =>
          val modelName = payload.path("model").asText("unknown")
          val inputItems = if payload.path("input").isArray then payload.path("input").size() else payload.path("messages").size()
          throw RuntimeException(s"Ollama request timed out after ${timeout.toSeconds}s (model=$modelName, input_items=$inputItems, request_bytes=$requestBytes)", error)
      finally ollamaRequestGate.release()

  /** Runs intake, repository preparation/inspection, file localization and WorkOrder creation. */
  final class LocalizationRunner(
      repository: RepositoryPort,
      llm: ChatModel,
      embedder: Embedder,
      cacheRoot: Path,
      workspaceRoot: Path,
      maxFiles: Int = 100000,
      maxCandidates: Int = 3,
      onStage: (String, String, String) => Unit = (_, _, _) => (),
      onLlmArtifact: LlmArtifact => Unit = _ => ()
  ):
    private val mapper = JsonMapper.builder().build()

    def run(rawTask: TaskSpec, manualResponse: Option[Path] = None): LocalizationRun =
      val task = inStage("task.validate")(validateTask(rawTask))
      val checkpoint = if manualResponse.nonEmpty then loadRepositoryCheckpoint(task) else None
      val base = inStage("repository.prepare")(checkpoint.map(_._1).getOrElse(repository.prepare(task, cacheRoot, workspaceRoot)))
      val snapshot = inStage("repository.inspect") {
        val value = checkpoint.map(_._2).getOrElse(repository.inspect(base, Set(".py"), maxFiles))
        saveRepositoryCheckpoint(task, base, value)
        logRepositorySnapshot(task, base, value)
        value
      }
      require(snapshot.files.nonEmpty, s"No Python source files found in ${task.repository}@${task.baseCommit}")
      val fileIds = snapshot.files.zipWithIndex.map { case (path, index) => f"F${index + 1}%06d" -> path }.toMap
      val tree = renderTree(task.repository.split("/").last, fileIds)
      val request = localizationRequest(task, snapshot, tree)
      val response = inStage("localization.files")(completeWithManual("localization.files", request, fileLocalizationSchema, task, manualResponse))
      val fileProposal = inStage("localization.validate.files") {
        try
          val validated = validateProposal(decodeProposal(response, fileIds), snapshot.files.toSet)
          logLocalizationDecision(task, "localization.files", validated)
          validated
        catch
          case error: Exception =>
            saveManualPacket("localization.files", request, fileLocalizationSchema, task, Some(response), Some(error.getMessage))
            throw error
      }
      val semanticCandidates = inStage("localization.embedding") {
        val cached = if manualResponse.nonEmpty then loadSemanticCandidates(task) else None
        cached.getOrElse {
          val computed = retrieveSimilarFiles(task, snapshot)
          saveSemanticCandidates(task, computed)
          computed
        }
      }
      val retrievalEvent = mapper.createObjectNode(); retrievalEvent.put("event_type", "semantic_retrieval"); retrievalEvent.put("step_id", "localization.embedding")
      val retrieved = retrievalEvent.putArray("candidates")
      semanticCandidates.foreach { hit => val item = retrieved.addObject(); item.put("path", hit.path); item.put("score", hit.score); item.put("evidence", hit.excerpt) }
      TaskKnowledgeLog.append(workspaceRoot, task.taskId, retrievalEvent)
      val merged = mergeCandidates(fileProposal.candidates, semanticCandidates)
      val contexts = merged.map { candidate =>
        val source = repository.read(snapshot.root, candidate.path, 200000L)
        val symbols = extractSymbols(source)
        val node = mapper.createObjectNode()
        node.put("path", candidate.path)
        node.put("file_localization_rank", fileProposal.candidates.find(_.path == candidate.path).map(_.rank).getOrElse(0))
        node.put("embedding_rank", semanticCandidates.indexWhere(_.path == candidate.path) match
          case -1 => 0
          case rank => rank + 1)
        node.put("embedding_score", candidate.embeddingScore.getOrElse(0.0))
        node.put("retrieval_evidence", candidate.evidence.getOrElse(""))
        val symbolArray = node.putArray("symbols")
        symbols.foreach(symbolArray.add)
        node.put("code_skeleton", symbols.mkString("\n"))
        node
      }
      val symbolRequest = symbolLocalizationRequest(task, contexts)
      val symbolResponse = inStage("localization.symbols")(completeWithManual("localization.symbols", symbolRequest, symbolLocalizationSchema, task, manualResponse))
      val report = inStage("localization.validate.symbols") {
        try
          val (reviewedResponse, rejected) = reviewSymbolCandidates(task, symbolResponse, contexts)
          require(reviewedResponse.path("candidates").size() > 0,
            s"All symbol candidates were rejected before validation: ${rejected.map(_._2).mkString("; ")}")
          val validated = decodeSymbolProposal(reviewedResponse, merged, contexts, fileProposal)
          logLocalizationDecision(task, "localization.symbols", validated)
          validated
        catch
          case error: Exception =>
            saveManualPacket("localization.symbols", symbolRequest, symbolLocalizationSchema, task, Some(symbolResponse), Some(error.getMessage))
            throw error
      }
      val order = inStage("work_order.create") {
        WorkOrder(
          s"${task.taskId}-work-order",
          report.candidates.map(_.path).distinct.take(8),
          Vector("git diff --check", "Python AST parse for changed Python files"),
          Vector("modify paths outside allowedPaths", "execute model-provided shell commands")
        )
      }
      LocalizationRun(task, base, snapshot, report, order)

    private def inStage[A](id: String)(operation: => A): A =
      onStage(id, "running", "실행 중")
      try
        val result = operation
        onStage(id, "completed", "완료")
        result
      catch
        case error: Throwable =>
          onStage(id, "failed", Option(error.getMessage).getOrElse(error.toString))
          throw error

    private final case class SemanticHit(path: String, score: Double, excerpt: String)

    private def checkpointDirectory(task: TaskSpec): Path = workspaceRoot.resolve(task.taskId).resolve("workflow-checkpoints").resolve(task.baseCommit.take(12))

    private def loadRepositoryCheckpoint(task: TaskSpec): Option[(Path, RepositorySnapshot)] =
      val path = checkpointDirectory(task).resolve("repository_snapshot.json")
      if !Files.isRegularFile(path) then None
      else
        val node = mapper.readTree(Files.readString(path, StandardCharsets.UTF_8))
        if node.path("repository").asText() != task.repository || node.path("base_commit").asText() != task.baseCommit then None
        else
          val files = node.path("files").elements().asScala.map(_.asText()).toVector
          val root = Path.of(node.path("root").asText())
          Option.when(Files.isDirectory(root))(root -> RepositorySnapshot(root, files))

    private def saveRepositoryCheckpoint(task: TaskSpec, base: Path, snapshot: RepositorySnapshot): Unit =
      val node = mapper.createObjectNode(); node.put("repository", task.repository); node.put("base_commit", task.baseCommit)
      node.put("base_repository", base.toString); node.put("root", snapshot.root.toString)
      val files = node.putArray("files"); snapshot.files.foreach(files.add)
      val path = checkpointDirectory(task).resolve("repository_snapshot.json")
      Files.createDirectories(path.getParent)
      Files.writeString(path, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node), StandardCharsets.UTF_8)

    private def logRepositorySnapshot(task: TaskSpec, base: Path, snapshot: RepositorySnapshot): Unit =
      val inventory = checkpointDirectory(task).resolve("repository_snapshot.json")
      val event = mapper.createObjectNode(); event.put("event_type", "repository_inspected")
      event.put("repository", task.repository); event.put("base_commit", task.baseCommit); event.put("base_path", base.toString)
      event.put("snapshot_path", snapshot.root.toString); event.put("python_file_count", snapshot.files.size)
      event.put("file_inventory_artifact", inventory.toString)
      val extensions = snapshot.files.groupBy(path => path.split("/").lastOption.getOrElse(path).split("\\.").lastOption.getOrElse(""))
      val counts = event.putObject("extension_counts"); extensions.toVector.sortBy(_._1).foreach { case (ext, files) => counts.put(ext, files.size) }
      val sample = event.putArray("sample_paths"); snapshot.files.take(40).foreach(sample.add)
      TaskKnowledgeLog.append(workspaceRoot, task.taskId, event)

    private def loadSemanticCandidates(task: TaskSpec): Option[Vector[SemanticHit]] =
      val path = checkpointDirectory(task).resolve("semantic_candidates.json")
      if !Files.isRegularFile(path) then None
      else
        val values = mapper.readTree(Files.readString(path)).elements().asScala.map(n => SemanticHit(n.path("path").asText(), n.path("score").asDouble(), n.path("excerpt").asText())).toVector
        Some(values)

    private def saveSemanticCandidates(task: TaskSpec, candidates: Vector[SemanticHit]): Unit =
      val values = mapper.createArrayNode()
      candidates.foreach { hit => val item = values.addObject(); item.put("path", hit.path); item.put("score", hit.score); item.put("excerpt", hit.excerpt) }
      val path = checkpointDirectory(task).resolve("semantic_candidates.json")
      Files.createDirectories(path.getParent)
      Files.writeString(path, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(values), StandardCharsets.UTF_8)

    private def retrieveSimilarFiles(task: TaskSpec, snapshot: RepositorySnapshot): Vector[SemanticHit] =
      val chunks = snapshot.files.filterNot(isTestPath).flatMap { path =>
        val text = try repository.read(snapshot.root, path, 1000000L) catch case _: Exception => ""
        splitCode(text).zipWithIndex.map { case (chunk, index) => (path, index, chunk) }
      }
      require(chunks.nonEmpty, "No eligible source chunks for embedding localization")
      val vectors = chunks.grouped(32).flatMap { batch =>
        embedder.embed(batch.map { case (path, _, text) => s"$path\n$text" }, "document")
      }.toVector
      val query = embedder.embed(Vector(task.problem), "query").head
      val ranked = chunks.zip(vectors).map { case ((path, index, text), vector) =>
        (cosine(query, vector), path, index, text)
      }.sortBy(hit => (-hit._1, hit._2, hit._3)).take(100)
      val seen = scala.collection.mutable.Set.empty[String]
      ranked.iterator.collect {
        case (score, path, _, text) if seen.add(path) => SemanticHit(path, score, text.take(360))
      }.take(20).toVector

    private def mergeCandidates(files: Vector[LocalizationCandidate], semantic: Vector[SemanticHit]): Vector[LocalizationCandidate] =
      val fileByPath = files.map(c => c.path -> c).toMap
      val semanticByPath = semantic.map(c => c.path -> c).toMap
      val order = (files.map(_.path) ++ semantic.map(_.path)).distinct
      order.sortBy { path =>
        val overlap = if fileByPath.contains(path) && semanticByPath.contains(path) then 0 else 1
        val rank = fileByPath.get(path).map(_.rank).getOrElse(1000 + semantic.indexWhere(_.path == path))
        (overlap, rank, path)
      }.take(6).zipWithIndex.map { case (path, index) =>
        val file = fileByPath.get(path)
        val hit = semanticByPath.get(path)
        LocalizationCandidate(path, index + 1, file.map(_.reason).getOrElse("Retrieved by local embedding similarity."), hit.map(_.score), hit.map(_.excerpt))
      }

    private def isTestPath(path: String): Boolean =
      path.toLowerCase.split("/").exists(part => part.startsWith("test") || part.endsWith("_test.py"))

    private def splitCode(text: String, chunkChars: Int = 1600): Vector[String] =
      if text.trim.isEmpty then Vector.empty
      else
        val out = Vector.newBuilder[String]
        var start = 0
        while start < text.length do
          var end = math.min(start + chunkChars, text.length)
          if end < text.length then
            val boundary = text.lastIndexOf('\n', end - 1)
            if boundary > start + chunkChars * 0.65 then end = boundary + 1
          val chunk = text.substring(start, end).trim
          if chunk.nonEmpty then out += chunk
          start = end
        out.result()

    private def cosine(left: Vector[Double], right: Vector[Double]): Double =
      require(left.size == right.size && left.nonEmpty, "Embedding vector dimension mismatch")
      val dot = left.zip(right).map(_ * _).sum
      val norm = math.sqrt(left.map(x => x * x).sum) * math.sqrt(right.map(x => x * x).sum)
      if norm == 0 then 0.0 else dot / norm

    private def validateTask(task: TaskSpec): TaskSpec =
      require(task.taskId.nonEmpty && task.problem.trim.nonEmpty, "task id and problem statement are required")
      val repo = task.repository.stripSuffix(".git")
      val parts = repo.split("/", -1)
      require(parts.length == 2 && parts.forall(_.matches("[A-Za-z0-9_.-]+")), "repository must be owner/name")
      require(task.baseCommit.matches("[0-9a-fA-F]{7,64}"), "base commit must be a 7-64 digit hex SHA")
      task.copy(repository = repo)

    private def renderTree(name: String, files: Map[String, String]): String =
      val root = scala.collection.mutable.Map.empty[String, Any]
      files.foreach { case (id, file) =>
        val parts = file.split("/")
        var node = root
        parts.dropRight(1).foreach { part =>
          node = node.getOrElseUpdate(part, scala.collection.mutable.Map.empty[String, Any]).asInstanceOf[scala.collection.mutable.Map[String, Any]]
        }
        node(parts.last) = id
      }
      val rows = scala.collection.mutable.ArrayBuffer(s"$name/")
      def visit(node: scala.collection.mutable.Map[String, Any], depth: Int): Unit =
        node.keys.toVector.sorted.foreach { key =>
          val value = node(key)
          value match
            case id: String => rows += s"${"  " * depth}$key [$id]"
            case children: scala.collection.mutable.Map[?, ?] =>
              rows += s"${"  " * depth}$key/"
              visit(children.asInstanceOf[scala.collection.mutable.Map[String, Any]], depth + 1)
        }
      visit(root, 1)
      rows.mkString("\n")

    private def localizationRequest(task: TaskSpec, snapshot: RepositorySnapshot, tree: String): JsonNode =
      val req = mapper.createObjectNode()
      req.put("schema_version", "1.0"); req.put("task_id", task.taskId); req.put("task_type", "file_localization")
      req.put("mission", "Rank the most suspicious source files using only the issue and supplied repository file tree. Do not invent repository facts or propose a patch.")
      val input = req.putObject("input")
      input.putObject("issue").put("title", task.problem.linesIterator.nextOption().getOrElse("" )).put("description", task.problem)
      val repo = input.putObject("repository"); repo.put("repo_id", task.repository); repo.put("base_commit", task.baseCommit)
      val sourceTree = repo.putObject("source_file_tree"); sourceTree.put("format", "hierarchical_source_tree"); sourceTree.put("tree", tree)
      sourceTree.put("truncated", false); sourceTree.put("file_count", snapshot.files.size); sourceTree.put("visible_file_count", snapshot.files.size)
      input.put("maximum_candidates", maxCandidates)
      val constraints = req.putArray("constraints")
      constraints.add(s"Return at most $maxCandidates files, selecting only file_id values explicitly shown in the supplied tree.")
      constraints.add("Each file is marked with a stable file_id such as F000001. Return file_id exactly; never type or reconstruct a path.")
      constraints.add("Rank candidates from most to least likely to require changes. Write reason, summary, and uncertainty in Korean. For each reason, give a concise evidence-based explanation using only the issue text and visible file/path names; clearly state uncertainty and do not invent code behavior.")
      constraints.add("Use only issue and file-tree evidence; do not infer code behavior or tests.")
      constraints.add("Do not propose a patch or request tools.")
      req

    private val fileLocalizationSchema: JsonNode =
      val root = mapper.createObjectNode()
      root.put("type", "object"); root.put("additionalProperties", false)
      val required = root.putArray("required"); Vector("candidates", "summary", "uncertainty").foreach(required.add)
      val properties = root.putObject("properties")
      val candidates = properties.putObject("candidates"); candidates.put("type", "array"); candidates.put("minItems", 1); candidates.put("maxItems", maxCandidates)
      val candidate = candidates.putObject("items"); candidate.put("type", "object"); candidate.put("additionalProperties", false)
      val candidateRequired = candidate.putArray("required"); Vector("file_id", "rank", "reason").foreach(candidateRequired.add)
      val candidateProperties = candidate.putObject("properties")
      candidateProperties.putObject("file_id").put("type", "string").put("pattern", "^F[0-9]{6}$")
      val rank = candidateProperties.putObject("rank"); rank.put("type", "integer"); rank.put("minimum", 1); rank.put("maximum", maxCandidates)
      candidateProperties.putObject("reason").put("type", "string").put("minLength", 1)
      properties.putObject("summary").put("type", "string")
      properties.putObject("uncertainty").put("type", "string")
      root

    private def decodeProposal(json: JsonNode, fileIds: Map[String, String]): LocalizationReport =
      require(json.path("candidates").isArray, "Localization response is missing candidates")
      val candidates = json.path("candidates").elements().asScala.map { item =>
        val fileId = item.path("file_id").asText("")
        val path = fileIds.getOrElse(fileId,
          throw IllegalArgumentException(s"Localization returned unknown file_id '$fileId'. Valid IDs include: ${fileIds.toVector.sortBy(_._1).take(8).map((id, path) => s"$id=$path").mkString(", ")}"))
        LocalizationCandidate(path, item.path("rank").asInt(0), item.path("reason").asText(""))
      }.toVector
      LocalizationReport(candidates, json.path("summary").asText(""), json.path("uncertainty").asText(""))

    private def validateProposal(proposal: LocalizationReport, knownPaths: Set[String]): LocalizationReport =
      require(proposal.candidates.nonEmpty, "Localization returned no candidate files")
      val invalid = proposal.candidates.find(c => !knownPaths(c.path))
      if invalid.nonEmpty then
        val path = invalid.get.path
        val closest = knownPaths.toVector.sortBy(candidate => levenshtein(path, candidate)).take(3)
        throw IllegalArgumentException(s"Localization returned a path absent from the repository snapshot: $path. Closest existing paths: ${closest.mkString(", ")}")
      require(proposal.candidates.forall(c => c.rank >= 1 && c.reason.nonEmpty), "Localization candidates require a positive rank and reason")
      val ranked = proposal.candidates.sortBy(c => (c.rank, c.path)).distinctBy(_.path).take(maxCandidates)
      proposal.copy(candidates = ranked)

    private def completeWithManual(stepId: String, request: JsonNode, schema: JsonNode, task: TaskSpec, manualResponse: Option[Path]): JsonNode =
      val packetPath = workspaceRoot.resolve(task.taskId).resolve("manual-llm/localization_request.json")
      manualResponse match
        case Some(path) if Files.isRegularFile(path) =>
          if Files.isRegularFile(packetPath) then
            val packet = mapper.readTree(Files.readString(packetPath))
            if packet.path("step_id").asText("") == stepId then return mapper.readTree(Files.readString(path))
          // Keep compatibility with a direct response file for the first localization request.
          if stepId == "localization.files" && !Files.isRegularFile(packetPath) then return mapper.readTree(Files.readString(path))
        case _ => ()
      // On a manual resume, reuse earlier successful LLM tasks so execution starts
      // at the failed task instead of spending calls and time repeating completed work.
      if manualResponse.nonEmpty then
        val cached = workspaceRoot.resolve(task.taskId).resolve("llm-artifacts").resolve(s"${stepId.replace('.', '_')}_response.json")
        if Files.isRegularFile(cached) then return mapper.readTree(Files.readString(cached))
      val prompt = buildManualPrompt(stepId, request, schema)
      try
        val response = llm.complete(request, Some(schema))
        saveLlmArtifacts(stepId, request, prompt, response, task)
        response
      catch
        case error: Exception =>
          val requestPath = saveManualPacket(stepId, request, schema, task, None, Some(Option(error.getMessage).getOrElse(error.toString)))
          val failure = mapper.createObjectNode(); failure.put("event_type", "llm_task_failed"); failure.put("step_id", stepId)
          failure.put("request_artifact", requestPath.toString); failure.put("error", Option(error.getMessage).getOrElse(error.toString))
          val knowledgePath = TaskKnowledgeLog.append(workspaceRoot, task.taskId, failure)
          onLlmArtifact(LlmArtifact(stepId, requestPath.resolveSibling(s"${stepId.replace('.', '_')}_prompt.txt"), None, Some(knowledgePath)))
          throw RuntimeException(s"Local LLM failed at $stepId: ${Option(error.getMessage).getOrElse(error.toString)}. Prompt and schema are available in the browser. Request packet: $requestPath", error)

    private def saveManualPacket(stepId: String, request: JsonNode, schema: JsonNode, task: TaskSpec, previousResponse: Option[JsonNode], validationError: Option[String]): Path =
      val manualDir = workspaceRoot.resolve(task.taskId).resolve("manual-llm")
      Files.createDirectories(manualDir)
      val requestPath = manualDir.resolve("localization_request.json")
      val prompt = new StringBuilder(buildManualPrompt(stepId, request, schema))
      validationError.foreach(error => prompt.append(s"\n\nPREVIOUS RESPONSE VALIDATION ERROR\n$error\nReturn a corrected response that fixes this error.\n"))
      previousResponse.foreach(value => prompt.append(s"\nPREVIOUS RESPONSE JSON\n${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(value)}\n"))
      val packet = mapper.createObjectNode()
      packet.put("step_id", stepId)
      packet.set[JsonNode]("request", request)
      packet.set[JsonNode]("response_schema", schema)
      packet.put("prompt", prompt.toString)
      previousResponse.foreach(value => packet.set[JsonNode]("previous_response", value))
      validationError.foreach(value => packet.put("validation_error", value))
      Files.writeString(requestPath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(packet))
      val promptPath = manualDir.resolve(s"${stepId.replace('.', '_')}_prompt.txt")
      Files.writeString(promptPath, prompt.toString)
      val responsePath = previousResponse.map { value =>
        val path = manualDir.resolve(s"${stepId.replace('.', '_')}_response.json")
        Files.writeString(path, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(value))
        path
      }
      val knowledgePath = validationError.map { error =>
        val event = mapper.createObjectNode(); event.put("event_type", "llm_response_validation_failed"); event.put("step_id", stepId); event.put("validation_error", error)
        event.put("request_artifact", requestPath.toString)
        previousResponse.foreach(value => event.set[JsonNode]("response", value))
        TaskKnowledgeLog.append(workspaceRoot, task.taskId, event)
      }
      onLlmArtifact(LlmArtifact(stepId, promptPath, responsePath, knowledgePath))
      requestPath

    private def saveLlmArtifacts(stepId: String, request: JsonNode, prompt: String, response: JsonNode, task: TaskSpec): Unit =
      val directory = workspaceRoot.resolve(task.taskId).resolve("llm-artifacts")
      Files.createDirectories(directory)
      val prefix = stepId.replace('.', '_')
      val promptPath = directory.resolve(s"${prefix}_prompt.txt")
      val requestPath = directory.resolve(s"${prefix}_request.json")
      val responsePath = directory.resolve(s"${prefix}_response.json")
      Files.writeString(promptPath, prompt)
      Files.writeString(requestPath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(request))
      Files.writeString(responsePath, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(response))
      val knowledgePath = TaskKnowledgeLog.append(workspaceRoot, task.taskId,
        TaskKnowledgeLog.llmTask(stepId, 1, promptPath, requestPath, responsePath, response))
      onLlmArtifact(LlmArtifact(stepId, promptPath, Some(responsePath), Some(knowledgePath)))

    private def logLocalizationDecision(task: TaskSpec, stepId: String, report: LocalizationReport): Unit =
      val event = mapper.createObjectNode(); event.put("event_type", "stage_decision"); event.put("step_id", stepId)
      event.put("decision_summary", report.summary); event.put("uncertainty", report.uncertainty)
      val selected = event.putArray("validated_candidates")
      report.candidates.foreach { candidate =>
        val item = selected.addObject(); item.put("path", candidate.path); item.put("rank", candidate.rank); item.put("reason", candidate.reason)
        candidate.symbol.foreach(item.put("symbol", _)); candidate.embeddingScore.foreach(item.put("embedding_score", _))
      }
      TaskKnowledgeLog.append(workspaceRoot, task.taskId, event)

    private def levenshtein(left: String, right: String): Int =
      val row = Array.tabulate(right.length + 1)(identity)
      left.indices.foreach { i =>
        var diagonal = row(0)
        row(0) = i + 1
        right.indices.foreach { j =>
          val above = row(j + 1)
          row(j + 1) = math.min(math.min(row(j + 1) + 1, row(j) + 1), diagonal + (if left(i) == right(j) then 0 else 1))
          diagonal = above
        }
      }
      row(right.length)

    private def buildManualPrompt(stepId: String, request: JsonNode, schema: JsonNode): String =
      s"""You are performing the `$stepId` task in a single-defect repair workflow.
         |Follow the request constraints exactly. Use only facts provided in the request. Do not propose or execute tools unless explicitly requested.
         |Return exactly one JSON object that conforms to the JSON Schema. Do not wrap it in Markdown or add commentary.
         |
         |REQUEST JSON
         |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(request)}
         |
         |RESPONSE JSON SCHEMA
         |${mapper.writerWithDefaultPrettyPrinter().writeValueAsString(schema)}
         |""".stripMargin

    private def extractSymbols(source: String): Vector[String] =
      val declaration = "^([ ]*)(async\\s+)?(def|class)\\s+([A-Za-z_][A-Za-z0-9_]*)".r
      val scopes = scala.collection.mutable.ArrayBuffer.empty[(Int, String)]
      val found = Vector.newBuilder[String]
      source.linesIterator.foreach { line =>
        declaration.findFirstMatchIn(line).foreach { m =>
          val indent = m.group(1).length
          while scopes.nonEmpty && scopes.last._1 >= indent do scopes.remove(scopes.size - 1)
          val name = m.group(4)
          val qualified = (scopes.map(_._2).toVector :+ name).mkString(".")
          found += qualified
          if m.group(3) == "class" || (m.group(3) == "def" && scopes.nonEmpty) then scopes += indent -> name
        }
      }
      found.result().distinct

    private def symbolLocalizationRequest(task: TaskSpec, contexts: Vector[JsonNode]): JsonNode =
      val req = mapper.createObjectNode()
      req.put("schema_version", "1.0"); req.put("task_id", task.taskId); req.put("task_type", "symbol_localization")
      req.put("mission", "From the supplied candidate-file symbol outlines, rank the most relevant classes or functions for the issue. Do not propose a patch or invent symbols.")
      val input = req.putObject("input")
      input.putObject("issue").put("title", task.problem.linesIterator.nextOption().getOrElse("" )).put("description", task.problem)
      val repository = input.putObject("repository"); repository.put("repo_id", task.repository); repository.put("base_commit", task.baseCommit)
      val candidates = repository.putArray("merged_candidate_files")
      contexts.foreach(candidates.add)
      input.putArray("related_tests")
      val constraints = req.putArray("constraints")
      constraints.add("Return only candidate paths and symbol names present in the supplied input.")
      constraints.add("Write reason, evidence observations, summary, and uncertainty in Korean. Cite evidence using a supplied path and symbol outline. Explain briefly which issue detail and symbol/excerpt support each candidate; distinguish direct evidence from inference.")
      constraints.add("Express uncertainty when the supplied context is insufficient.")
      constraints.add("Do not propose a patch or request tools.")
      req

    private def reviewSymbolCandidates(task: TaskSpec, response: JsonNode, contexts: Vector[JsonNode]): (JsonNode, Vector[(JsonNode, String)]) =
      require(response.path("candidates").isArray, "Symbol localization response is missing candidates")
      val allowed = contexts.map(c => c.path("path").asText() -> c.path("symbols").elements().asScala.map(_.asText()).toSet).toMap
      val accepted = mapper.createArrayNode()
      val rejected = Vector.newBuilder[(JsonNode, String)]
      response.path("candidates").elements().asScala.foreach { candidate =>
        val path = candidate.path("path").asText("")
        val symbolNode = candidate.path("symbol")
        val symbol = if symbolNode.isNull || symbolNode.isMissingNode then None else Some(symbolNode.asText())
        val reason =
          if !allowed.contains(path) then Some(s"경로 '$path'가 제공된 후보 파일 문맥에 없습니다.")
          else if symbol.exists(name => !allowed(path)(name)) then Some(s"심볼 '${symbol.get}'가 '$path'의 제공 심볼 목록에 없습니다.")
          else None
        reason match
          case Some(message) => rejected += candidate.deepCopy[JsonNode]() -> message
          case None => accepted.add(candidate.deepCopy[JsonNode]())
      }
      val rejectedValues = rejected.result()
      val reviewed = response.deepCopy[ObjectNode]()
      reviewed.set[JsonNode]("candidates", accepted)
      val event = mapper.createObjectNode(); event.put("event_type", "symbol_candidate_review"); event.put("step_id", "localization.validate.symbols")
      event.put("received_count", response.path("candidates").size()); event.put("accepted_count", accepted.size()); event.put("rejected_count", rejectedValues.size)
      val acceptedLog = event.putArray("accepted_candidates")
      accepted.elements().asScala.foreach { candidate =>
        val item = acceptedLog.addObject(); item.put("path", candidate.path("path").asText()); item.put("symbol", candidate.path("symbol").asText("")); item.put("rank", candidate.path("rank").asInt())
      }
      val rejectedLog = event.putArray("rejected_candidates")
      rejectedValues.foreach { case (candidate, reason) =>
        val item = rejectedLog.addObject(); item.put("path", candidate.path("path").asText()); item.put("symbol", candidate.path("symbol").asText("")); item.put("rank", candidate.path("rank").asInt()); item.put("reason", reason)
      }
      TaskKnowledgeLog.append(workspaceRoot, task.taskId, event)
      (reviewed, rejectedValues)

    private val symbolLocalizationSchema: JsonNode =
      val root = mapper.createObjectNode()
      root.put("type", "object"); root.put("additionalProperties", false)
      val required = root.putArray("required"); Vector("candidates", "summary", "uncertainty").foreach(required.add)
      val properties = root.putObject("properties")
      val candidates = properties.putObject("candidates"); candidates.put("type", "array"); candidates.put("minItems", 1); candidates.put("maxItems", 10)
      val candidate = candidates.putObject("items"); candidate.put("type", "object"); candidate.put("additionalProperties", false)
      val candidateRequired = candidate.putArray("required"); Vector("path", "symbol", "rank", "reason", "evidence").foreach(candidateRequired.add)
      val candidateProperties = candidate.putObject("properties")
      candidateProperties.putObject("path").put("type", "string").put("minLength", 1)
      val symbolTypes = candidateProperties.putObject("symbol").putArray("type"); symbolTypes.add("string"); symbolTypes.add("null")
      val rank = candidateProperties.putObject("rank"); rank.put("type", "integer"); rank.put("minimum", 1)
      candidateProperties.putObject("reason").put("type", "string")
      val evidence = candidateProperties.putObject("evidence"); evidence.put("type", "array"); evidence.put("minItems", 1)
      val evidenceItem = evidence.putObject("items"); evidenceItem.put("type", "object"); evidenceItem.put("additionalProperties", false)
      val evidenceRequired = evidenceItem.putArray("required"); Vector("source", "reference", "observation").foreach(evidenceRequired.add)
      val evidenceProperties = evidenceItem.putObject("properties")
      val source = evidenceProperties.putObject("source").putArray("enum"); Vector("issue", "symbol", "excerpt", "test").foreach(source.add)
      evidenceProperties.putObject("reference").put("type", "string")
      evidenceProperties.putObject("observation").put("type", "string")
      properties.putObject("summary").put("type", "string")
      properties.putObject("uncertainty").put("type", "string")
      root

    private def decodeSymbolProposal(response: JsonNode, files: Vector[LocalizationCandidate], contexts: Vector[JsonNode], fileReport: LocalizationReport): LocalizationReport =
      require(response.path("candidates").isArray && response.path("candidates").size > 0, "Symbol localization returned no candidates")
      val allowed = contexts.map(c => c.path("path").asText() -> c.path("symbols").elements().asScala.map(_.asText()).toSet).toMap
      val decoded = response.path("candidates").elements().asScala.map { c =>
        val path = c.path("path").asText("")
        val symbolNode = c.path("symbol")
        val symbol = if symbolNode.isNull || symbolNode.isMissingNode then None else Some(symbolNode.asText())
        require(allowed.contains(path), s"Symbol localization returned an unknown candidate path: $path")
        require(symbol.forall(allowed(path)), s"Symbol localization returned a symbol absent from the supplied outline: ${symbol.getOrElse("")}")
        val evidence = c.path("evidence").elements().asScala.map(e => s"${e.path("reference").asText()}: ${e.path("observation").asText()}").mkString("; ")
        LocalizationCandidate(path, c.path("rank").asInt(0), c.path("reason").asText("") + (if evidence.nonEmpty then s" Evidence: $evidence" else ""), files.find(_.path == path).flatMap(_.embeddingScore), files.find(_.path == path).flatMap(_.evidence), symbol)
      }.toVector.sortBy(c => (c.rank, c.path)).distinctBy(c => (c.path, c.symbol)).take(10)
      LocalizationReport(decoded, response.path("summary").asText(fileReport.summary), response.path("uncertainty").asText(fileReport.uncertainty))
