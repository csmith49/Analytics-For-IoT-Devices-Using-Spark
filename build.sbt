name := "Analytics-For-IoT-Devices-Using-Spark"

version := "0.1.0-SNAPSHOT"

// Migration: Updated from Scala 2.11.12 to 2.12.10 for Spark 3.0 compatibility
scalaVersion := "2.12.10"
// Migration: Updated from Spark 2.4.0 to 3.0.0
val sparkVersion = "3.0.0"
val slf4jVersion = "1.7.16"
val log4jVersion = "1.2.17"
// Migration: Updated Cassandra connector for Spark 3.0 compatibility
val sparkCassandraConnectorVersion = "3.0.0"

val sparkAndDependencies = Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-hive" % sparkVersion,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion
)

libraryDependencies ++= sparkAndDependencies
//  .map(_ % "provided")

libraryDependencies ++= Seq(

  // Migration: Updated Cassandra connector for Scala 2.12 and Spark 3.0
  "com.datastax.spark" % "spark-cassandra-connector_2.12" % sparkCassandraConnectorVersion,

  // Migration: Updated ScalaTest for Scala 2.12 compatibility
  "org.scalatest" %% "scalatest" % "3.2.0" % "test",

  "com.typesafe" % "config" % "1.3.3",
  "com.github.scopt" %% "scopt" % "3.7.1"

)
