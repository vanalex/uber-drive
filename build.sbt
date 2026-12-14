val scala3Version = "3.10.1"

lazy val root = project
  .in(file("."))
  .settings(
    name := "uber-drive",
    version := "0.1.0-SNAPSHOT",

    scalaVersion := scala3Version,

    libraryDependencies ++= Seq(
      "redis.clients"  % "jedis"      % "5.2.0",
      "org.postgresql" % "postgresql" % "42.7.4",
      "org.flywaydb"   % "flyway-core"                % "13.14.0",
      "org.flywaydb"   % "flyway-database-postgresql" % "13.14.0",
      "org.slf4j"      % "slf4j-nop"  % "2.0.16",
      "org.scalameta" %% "munit"      % "1.3.6" % Test
    ),

    // The integration suites share one Redis and one Postgres.
    Test / parallelExecution := false
  )
