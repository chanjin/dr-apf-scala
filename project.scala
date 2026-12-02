//> using scala 3.7.3
//> using dep com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.20.1
//> using dep com.hubspot.jinjava:jinjava:2.8.5

package drapf

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory
import com.hubspot.jinjava.Jinjava
import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*

/** Minimal DSL inspection CLI. Workflow execution belongs to named stage handlers. */
object Main:
  private val yamlMapper = new ObjectMapper(new YAMLFactory())
  private val templateEngine = new Jinjava()

  def main(args: Array[String]): Unit =
    args.toList match
      case "inspect" :: file :: Nil => inspect(Paths.get(file))
      case "render" :: file :: context :: Nil => render(Paths.get(file), Paths.get(context))
      case _ =>
        println("Usage: scala run . -- inspect <workflow.yaml> | render <template.yaml.j2> <context.json>")

  private def inspect(path: Path): Unit =
    val root = yamlMapper.readTree(Files.readString(path))
    require(root != null && root.isObject, s"Workflow root must be a YAML mapping: $path")
    val steps = root.path("steps")
    require(steps.isArray, "Expected top-level steps to be a sequence")
    val names = steps.elements().asScala.map(_.path("id").asText("")).toList
    require(names.forall(_.nonEmpty), "Every stage must have a non-empty id")
    require(names.distinct.size == names.size, "Workflow stage ids must be unique")
    println(s"Workflow: ${root.path("workflow_id").asText("<unnamed>")}")
    names.zipWithIndex.foreach { case (name, index) => println(f"${index + 1}%02d  $name") }

  private def render(path: Path, contextPath: Path): Unit =
    val context = new ObjectMapper().readValue(
      Files.readString(contextPath),
      new TypeReference[java.util.Map[String, Object]]() {}
    )
    val rendered = templateEngine.render(Files.readString(path), context)
    println(rendered)
