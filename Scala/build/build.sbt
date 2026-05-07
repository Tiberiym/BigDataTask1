name := "nyc-crash-processor"
version := "1.0"
scalaVersion := "2.12.12"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.2.0",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.2.0",
  "org.apache.spark" %% "spark-streaming" % "3.2.0",
  "org.postgresql" % "postgresql" % "42.5.0",
  "com.typesafe" % "config" % "1.4.2"
)