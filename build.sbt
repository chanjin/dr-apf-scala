ThisBuild / scalaVersion := "3.7.3"
ThisBuild / organization := "drapf"
ThisBuild / version := "0.1.0-SNAPSHOT"

lazy val root = (project in file("."))
  .settings(
    name := "dr-apf-scala",
    Compile / unmanagedSourceDirectories ++= Seq(
      baseDirectory.value / "implementations" / "agentless" / "src" / "main" / "scala"
    ),
    libraryDependencies ++= Seq(
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.20.1",
      "com.hubspot.jinjava" % "jinjava" % "2.8.5",
      "org.scalameta" %% "munit" % "1.1.1" % Test
    ),
    Compile / run / mainClass := Some("drapf.Main")
  )
