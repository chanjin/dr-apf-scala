package drapf.agentless

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant
import scala.jdk.CollectionConverters.*

/** Append-only, machine-readable evidence log for future repair knowledge cards. */
object TaskKnowledgeLog:
  private val mapper = JsonMapper.builder().build()

  def path(workspaceRoot: Path, taskId: String): Path = workspaceRoot.resolve(taskId).resolve("task-knowledge.jsonl")

  def append(workspaceRoot: Path, taskId: String, event: ObjectNode): Path = synchronized {
    event.put("schema_version", "1.0")
    event.put("task_id", taskId)
    event.put("recorded_at", Instant.now().toString)
    val destination = path(workspaceRoot, taskId)
    Files.createDirectories(destination.getParent)
    Files.writeString(destination, mapper.writeValueAsString(event) + "\n", StandardCharsets.UTF_8,
      StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)
    destination
  }

  def llmTask(
      stepId: String,
      attempt: Int,
      promptPath: Path,
      requestPath: Path,
      responsePath: Path,
      response: JsonNode
  ): ObjectNode =
    val event = mapper.createObjectNode()
    event.put("event_type", "llm_task_completed")
    event.put("step_id", stepId)
    event.put("attempt", attempt)
    event.put("prompt_artifact", promptPath.toString)
    event.put("request_artifact", requestPath.toString)
    event.put("response_artifact", responsePath.toString)
    val rationale = event.putObject("rationale")
    Vector("summary", "uncertainty", "root_cause_hypothesis", "regression_test_rationale", "patch_explanation")
      .foreach(key => if response.has(key) then rationale.set[JsonNode](key, response.get(key)))
    if response.path("candidates").isArray then
      val choices = event.putArray("ranked_candidates")
      response.path("candidates").elements().asScala.foreach(node => choices.add(node.deepCopy[JsonNode]()))
    event
