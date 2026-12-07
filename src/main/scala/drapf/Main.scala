package drapf

import drapf.agentless.AgentlessS0
import drapf.agentless.RuntimePorts.{GitRepositoryAdapter, LocalizationRunner, OllamaClient, TaskSpec}
import drapf.agentless.LocalWebApp
import com.hubspot.jinjava.Jinjava
import java.nio.file.{Files, Path, Paths}

/** Utilities for rendering prompt templates and documenting Scala workflows. */
object Main:
  private val templateEngine = new Jinjava()

  def main(args: Array[String]): Unit =
    args.toList match
      case "workflow-doc" :: file :: Nil =>
        val path = Paths.get(file)
        Files.createDirectories(path.toAbsolutePath.getParent)
        Files.writeString(path, AgentlessS0.documentation)
      case "serve" :: portText :: Nil =>
        startWeb(portText.toInt)
      case "serve" :: Nil =>
        startWeb(8000)
      case "localize" :: taskId :: repository :: commit :: rest if rest.nonEmpty =>
        val manualIndex = rest.indexOf("--manual-response")
        val manual = if manualIndex >= 0 && manualIndex + 1 < rest.length then Some(Paths.get(rest(manualIndex + 1))) else None
        val problemParts = if manualIndex >= 0 then rest.take(manualIndex) else rest
        require(problemParts.nonEmpty, "Problem statement is required")
        val ollama = new OllamaClient()
        val result = new LocalizationRunner(
          new GitRepositoryAdapter(),
          ollama,
          ollama,
          Paths.get(sys.env.getOrElse("DR_APF_REPO_CACHE", "runs/repo-cache")),
          Paths.get(sys.env.getOrElse("DR_APF_WORKSPACES", "workspaces"))
        ).run(TaskSpec(taskId, repository, commit, problemParts.mkString(" ")), manual)
        println(s"Task: ${result.task.taskId} (${result.task.repository}@${result.task.baseCommit})")
        result.report.candidates.foreach(c => println(s"${c.rank}. ${c.path}: ${c.reason}"))
        println(s"Work order: ${result.workOrder.id}; allowed paths: ${result.workOrder.allowedPaths.mkString(", ")}")
      case "render" :: file :: context :: Nil => render(Paths.get(file), Paths.get(context))
      case _ =>
        println("Usage: sbt 'run serve [port]' | 'run workflow-doc <output.md>' | 'run localize <task-id> <owner/repo> <base-commit> <problem statement>' | 'run render <template.yaml.j2> <context.json>'")

  private def startWeb(port: Int): Unit =
    new LocalWebApp(
      port,
      Paths.get(sys.env.getOrElse("DR_APF_REPO_CACHE", "runs/repo-cache")),
      Paths.get(sys.env.getOrElse("DR_APF_WORKSPACES", "workspaces")),
      Paths.get(sys.env.getOrElse("DR_APF_TEST_JSONL", "shared/datasets/swebench_lite/test.jsonl"))
    ).start()
    Thread.currentThread().join()

  private def render(path: Path, contextPath: Path): Unit =
    val context = com.fasterxml.jackson.databind.json.JsonMapper.builder().build()
      .readValue(Files.readString(contextPath), classOf[java.util.Map[String, Object]])
    val rendered = templateEngine.render(Files.readString(path), context)
    println(rendered)
