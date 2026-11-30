name := "YELP_ETL"

version := "0.1"

scalaVersion := "2.12.21"

libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.3.1"

libraryDependencies += "org.apache.spark" %% "spark-core" % "3.3.1"

libraryDependencies += "org.postgresql" % "postgresql" % "42.7.3"

libraryDependencies += "com.oracle.database.jdbc" % "ojdbc8" % "19.3.0.0"

// Fork JVM for run to apply Java options
fork := true

// Java 17 compatibility options for Spark
javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
)

javaOptions += "-Dfile.encoding=UTF-8"

scalacOptions += "-encoding" 
scalacOptions += "utf8"

outputStrategy := Some(StdoutOutput)

run / javaOptions += "-Xmx16g"
run / fork := true