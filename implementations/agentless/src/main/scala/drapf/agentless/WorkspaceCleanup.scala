package drapf.agentless

import java.nio.charset.StandardCharsets
import java.nio.file.{FileVisitResult, Files, LinkOption, Path, SimpleFileVisitor}
import java.nio.file.attribute.BasicFileAttributes
import scala.collection.mutable.ArrayBuffer

/** Removes per-task Git checkouts while preserving the shared repository object cache and run artifacts. */
object WorkspaceCleanup:
  final case class TaskWorkspace(taskId: String, repository: String, baseCommit: String)
  final case class Candidate(taskId: String, path: Path, bytes: Long)
  final case class Preview(candidates: Vector[Candidate], skipped: Vector[String]):
    def bytes: Long = candidates.map(_.bytes).sum
  final case class Result(removed: Vector[Candidate], failures: Vector[(Candidate, String)], skipped: Vector[String]):
    def bytes: Long = removed.map(_.bytes).sum

  def preview(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace]): Preview =
    plan(cacheRoot, workspaceRoot, tasks, estimateBytes = true)

  def sharedBasePath(workspaceRoot: Path, task: TaskWorkspace): Path =
    validateTask(task)
    val parts = task.repository.stripSuffix(".git").split("/", -1)
    workspaceRoot.toAbsolutePath.normalize().resolve("_shared-checkouts")
      .resolve(s"${parts(0)}__${parts(1)}").resolve(task.baseCommit.toLowerCase).resolve("base")

  def developerPath(workspaceRoot: Path, task: TaskWorkspace): Path =
    validateTask(task)
    workspaceRoot.toAbsolutePath.normalize().resolve(task.taskId).resolve(task.baseCommit.take(12)).resolve("developer")

  def previewSharedBases(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace]): Preview =
    planSharedBases(cacheRoot, workspaceRoot, tasks, estimateBytes = true)

  def cleanSharedBases(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace], estimateBytes: Boolean = true): Result =
    val cleanupPlan = planSharedBases(cacheRoot, workspaceRoot, tasks, estimateBytes)
    val removed = ArrayBuffer.empty[Candidate]
    val failures = ArrayBuffer.empty[(Candidate, String)]
    cleanupPlan.candidates.foreach { candidate =>
      tasks.find(_.taskId == candidate.taskId) match
        case None => failures += candidate -> "태스크 메타데이터를 찾을 수 없음"
        case Some(task) if !isInsideSharedWorkspace(workspaceRoot, candidate.path) =>
          failures += candidate -> "공유 체크아웃 경로가 workspace 내부가 아님"
        case Some(task) =>
          verifyWorktree(cacheRoot, task, candidate.path) match
            case Left(reason) => failures += candidate -> reason
            case Right(cache) =>
              try
                run(Vector("git", "--git-dir", cache.toString, "worktree", "remove", "--force", candidate.path.toString), captureOutput = false)
                if Files.exists(candidate.path, LinkOption.NOFOLLOW_LINKS) then failures += candidate -> "Git이 공유 체크아웃을 제거하지 못함"
                else
                  run(Vector("git", "--git-dir", cache.toString, "worktree", "prune", "--expire", "now"), captureOutput = false)
                  removeEmptyParents(candidate.path.getParent, workspaceRoot.toAbsolutePath.normalize().resolve("_shared-checkouts"))
                  removed += candidate
              catch case error: Exception => failures += candidate -> Option(error.getMessage).getOrElse(error.toString)
    }
    Result(removed.toVector, failures.toVector, cleanupPlan.skipped)

  private def planSharedBases(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace], estimateBytes: Boolean): Preview =
    val candidates = ArrayBuffer.empty[Candidate]
    val skipped = ArrayBuffer.empty[String]
    tasks.groupBy(t => (t.repository, t.baseCommit.toLowerCase)).values.map(_.head).foreach { task =>
      val path = sharedBasePath(workspaceRoot, task)
      if !Files.exists(path, LinkOption.NOFOLLOW_LINKS) then ()
      else if Files.isSymbolicLink(path) || !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) || !isInsideSharedWorkspace(workspaceRoot, path) then
        skipped += s"${task.taskId}: 안전한 공유 Git 작업 트리가 아님"
      else verifyWorktree(cacheRoot, task, path) match
        case Right(_) => candidates += Candidate(task.taskId, path, if estimateBytes then directoryBytes(path) else 0L)
        case Left(reason) => skipped += s"${task.taskId}: 공유 체크아웃 보존 ($reason)"
    }
    Preview(candidates.toVector.sortBy(_.path.toString), skipped.toVector)

  private def validateTask(task: TaskWorkspace): Unit =
    val repoParts = task.repository.stripSuffix(".git").split("/", -1)
    require(task.taskId.matches("[A-Za-z0-9_.-]+") && repoParts.length == 2 && repoParts.forall(_.matches("[A-Za-z0-9_.-]+")) && task.baseCommit.matches("[0-9a-fA-F]{7,64}"),
      "Unsafe task identity supplied to workspace cleanup")

  private def isInsideSharedWorkspace(workspaceRoot: Path, path: Path): Boolean =
    try
      val root = workspaceRoot.toRealPath()
      val shared = root.resolve("_shared-checkouts")
      !Files.isSymbolicLink(shared) && path.toRealPath().startsWith(shared.toRealPath())
    catch case _: Exception => false

  private def removeEmptyParents(start: Path, boundary: Path): Unit =
    var current = start
    while current != null && current.startsWith(boundary) && current != boundary do
      try
        val entries = Files.list(current)
        val empty = try !entries.findAny().isPresent finally entries.close()
        if empty then Files.deleteIfExists(current) else return
      catch case _: Exception => return
      current = current.getParent

  private def plan(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace], estimateBytes: Boolean): Preview =
    val candidates = ArrayBuffer.empty[Candidate]
    val skipped = ArrayBuffer.empty[String]
    tasks.foreach { task =>
      checkoutPaths(workspaceRoot, task).foreach { path =>
        if !Files.exists(path, LinkOption.NOFOLLOW_LINKS) then ()
        else if Files.isSymbolicLink(path) || !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) then
          skipped += s"${task.taskId}: 안전한 Git 작업 트리가 아님 (${path.getFileName})"
        else if !isInsideTaskWorkspace(workspaceRoot, task, path) then
          skipped += s"${task.taskId}: 작업 트리 경로가 태스크 작업 공간 밖에 있음 (${path.getFileName})"
        else
          verifyWorktree(cacheRoot, task, path) match
            case Right(_) => candidates += Candidate(task.taskId, path, if estimateBytes then directoryBytes(path) else 0L)
            case Left(reason) => skipped += s"${task.taskId}: ${path.getFileName} 보존 ($reason)"
      }
    }
    Preview(candidates.toVector.sortBy(c => (c.taskId, c.path.getFileName.toString)), skipped.toVector)

  def clean(cacheRoot: Path, workspaceRoot: Path, tasks: Vector[TaskWorkspace], estimateBytes: Boolean = true): Result =
    val cleanupPlan = plan(cacheRoot, workspaceRoot, tasks, estimateBytes)
    val removed = ArrayBuffer.empty[Candidate]
    val failures = ArrayBuffer.empty[(Candidate, String)]
    cleanupPlan.candidates.sortBy(c => (c.taskId, if c.path.getFileName.toString == "developer" then 0 else 1)).foreach { candidate =>
      tasks.find(_.taskId == candidate.taskId) match
        case None => failures += candidate -> "태스크 메타데이터를 찾을 수 없음"
        case Some(task) =>
          if !isInsideTaskWorkspace(workspaceRoot, task, candidate.path) then failures += candidate -> "작업 트리 경로가 태스크 작업 공간 밖에 있음"
          else verifyWorktree(cacheRoot, task, candidate.path) match
            case Left(reason) => failures += candidate -> reason
            case Right(cache) =>
              try
                run(Vector("git", "--git-dir", cache.toString, "worktree", "remove", "--force", candidate.path.toString), captureOutput = false)
                if Files.exists(candidate.path, LinkOption.NOFOLLOW_LINKS) then failures += candidate -> "Git이 작업 트리를 제거하지 못함"
                else removed += candidate
              catch case error: Exception => failures += candidate -> Option(error.getMessage).getOrElse(error.toString)
    }
    Result(removed.toVector, failures.toVector, cleanupPlan.skipped)

  private def checkoutPaths(workspaceRoot: Path, task: TaskWorkspace): Vector[Path] =
    validateTask(task)
    val root = workspaceRoot.toAbsolutePath.normalize()
    val commitDir = root.resolve(task.taskId).resolve(task.baseCommit.take(12)).normalize()
    require(commitDir.startsWith(root.resolve(task.taskId).normalize()), "Cleanup path escaped task workspace")
    Vector(commitDir.resolve("developer"), commitDir.resolve("base"))

  private def verifyWorktree(cacheRoot: Path, task: TaskWorkspace, path: Path): Either[String, Path] =
    try
      val parts = task.repository.stripSuffix(".git").split("/", -1)
      val cache = cacheRoot.toAbsolutePath.normalize().resolve(s"${parts(0)}__${parts(1)}.git")
      if !Files.isDirectory(cache, LinkOption.NOFOLLOW_LINKS) then Left("공유 저장소 캐시가 없어 소유권을 확인할 수 없음")
      else
        val actual = Path.of(run(Vector("git", "-C", path.toString, "rev-parse", "--path-format=absolute", "--git-common-dir")).trim)
          .toAbsolutePath.normalize()
        if actual != cache.toRealPath() then Left("공유 저장소와 연결된 작업 트리가 아님") else Right(cache.toRealPath())
    catch case error: Exception => Left(Option(error.getMessage).getOrElse(error.toString))

  private def isInsideTaskWorkspace(workspaceRoot: Path, task: TaskWorkspace, path: Path): Boolean =
    try
      val root = workspaceRoot.toRealPath()
      val taskRoot = root.resolve(task.taskId)
      val commitRoot = taskRoot.resolve(task.baseCommit.take(12))
      !Files.isSymbolicLink(taskRoot) && !Files.isSymbolicLink(commitRoot) &&
        path.toRealPath().startsWith(taskRoot.toRealPath()) && commitRoot.toRealPath().startsWith(root)
    catch case _: Exception => false

  private def directoryBytes(root: Path): Long =
    var total = 0L
    Files.walkFileTree(root, new SimpleFileVisitor[Path]:
      override def visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult =
        if attrs.isRegularFile then total += attrs.size()
        FileVisitResult.CONTINUE
    )
    total

  private def run(command: Vector[String], captureOutput: Boolean = true): String =
    val builder = new ProcessBuilder(command*)
    if captureOutput then builder.redirectErrorStream(true)
    else
      builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
      builder.redirectError(ProcessBuilder.Redirect.DISCARD)
    val process = builder.start()
    val output = if captureOutput then new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8) else ""
    if !process.waitFor(2, java.util.concurrent.TimeUnit.MINUTES) then
      process.destroyForcibly()
      throw IllegalStateException(s"Timed out: ${command.take(4).mkString(" ")}")
    if process.exitValue() != 0 then throw IllegalStateException(s"${command.take(4).mkString(" ")}: ${output.takeRight(1200)}")
    output
