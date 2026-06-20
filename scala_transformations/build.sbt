name := "jar-validation-check"

val baseVersion = "1.0.8"
val gitHash = sys.env.getOrElse("GIT_HASH", "")
version := (if (gitHash.nonEmpty) s"$baseVersion+$gitHash" else baseVersion)

scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % "3.5.2" % "provided",
  "org.apache.spark" %% "spark-sql"    % "3.5.2" % "provided",
  "io.delta"         %% "delta-spark"  % "3.2.0" % "provided",
  "org.scalatest"    %% "scalatest"    % "3.2.17" % "test",
  "org.apache.spark" %% "spark-core"   % "3.5.2" % "test",
  "org.apache.spark" %% "spark-sql"    % "3.5.2" % "test"
)

// Do NOT bundle the Scala standard library — the cluster provides its own
assemblyPackageScala / assembleArtifact := false

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}

assembly / mainClass := Some("com.cognira.dq.SilverPipelineJob")

// Fork JVM for tests — Spark 3.5 on Java 17 requires module opens
Test / fork := true
Test / javaOptions ++= Seq(
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED"
)
