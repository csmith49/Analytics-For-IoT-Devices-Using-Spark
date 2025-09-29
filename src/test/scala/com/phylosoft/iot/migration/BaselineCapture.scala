package com.phylosoft.iot.migration

import org.apache.spark.sql.SparkSession
import java.io.{File, PrintWriter}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * Utility to capture baseline behavior before migration
 * Runs key tests and saves output for comparison after migration
 */
object BaselineCapture {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Baseline Capture - Spark 2.4")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"))
    val outputFile = new File(s"migration_baseline_$timestamp.txt")
    val writer = new PrintWriter(outputFile)

    try {
      writer.println("=== SPARK 2.4 BASELINE CAPTURE ===")
      writer.println(s"Timestamp: $timestamp")
      writer.println(s"Spark Version: ${spark.version}")
      writer.println(s"Scala Version: ${scala.util.Properties.versionString}")
      writer.println()

      // Capture console output
      val originalOut = System.out
      val baos = new java.io.ByteArrayOutputStream()
      val ps = new java.io.PrintStream(baos)
      System.setOut(ps)

      // Run the migration test suite
      val testSuite = new MigrationTestSuite()
      testSuite.beforeAll()

      try {
        testSuite.testTimestampParsing()
        testSuite.testNullOrdering()
        testSuite.testDecimalPrecision()
        testSuite.testJsonSchemaInference()
        testSuite.testStreamingCompatibility()
      } finally {
        testSuite.afterAll()
      }

      // Restore output and capture results
      System.setOut(originalOut)
      val testOutput = baos.toString()
      writer.println(testOutput)

      writer.println("=== END BASELINE CAPTURE ===")
      println(s"Baseline captured to: ${outputFile.getAbsolutePath}")

    } catch {
      case e: Exception =>
        writer.println(s"ERROR during baseline capture: ${e.getMessage}")
        e.printStackTrace(writer)
    } finally {
      writer.close()
      spark.stop()
    }
  }
}