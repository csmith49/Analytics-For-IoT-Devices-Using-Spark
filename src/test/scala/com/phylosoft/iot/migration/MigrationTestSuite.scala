package com.phylosoft.iot.migration

import com.phylosoft.iot.data.JsonSchemas
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
// Migration: Updated ScalaTest imports for version 3.2.0 compatibility
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

/**
 * Migration test suite to verify Spark 2.4 to 3.0 compatibility
 * Tests focus on known breaking changes:
 * - Timestamp parsing behavior
 * - Null ordering in sorts
 * - Decimal precision handling
 * - Schema inference differences
 */
class MigrationTestSuite extends AnyFunSuite with BeforeAndAfterAll {

  var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("Migration Test Suite")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "false") // Disable AQE for consistent results
      .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  test("Timestamp parsing behavior should be consistent") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test various timestamp formats that might behave differently in Spark 3.0
    val timestampData = Seq(
      ("2019-03-10T10:30:00", "ISO format"),
      ("2019-03-10 10:30:00", "SQL format"),
      ("1552210200000", "Unix milliseconds"),
      ("1552210200", "Unix seconds"),
      ("invalid_timestamp", "Invalid format")
    ).toDF("timestamp_str", "format_type")

    // Test to_timestamp function behavior
    val parsedTimestamps = timestampData
      .withColumn("parsed_timestamp", to_timestamp(col("timestamp_str")))
      .withColumn("parsed_timestamp_format", to_timestamp(col("timestamp_str"), "yyyy-MM-dd HH:mm:ss"))

    val results = parsedTimestamps.collect()
    
    // Capture baseline behavior for comparison after migration
    println("=== Timestamp Parsing Baseline (Spark 2.4) ===")
    results.foreach { row =>
      println(s"Input: ${row.getString(0)}, Type: ${row.getString(1)}, " +
        s"Parsed: ${row.getTimestamp(2)}, Formatted: ${row.getTimestamp(3)}")
    }
    
    // Assertions for expected Spark 2.4 behavior
    assert(results.length == 5)
    // In Spark 2.4, invalid timestamps typically return null
    val invalidRow = results.find(_.getString(1) == "Invalid format").get
    assert(invalidRow.getTimestamp(2) == null, "Invalid timestamp should return null in Spark 2.4")
  }

  test("Null ordering behavior should be consistent") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val nullData = Seq(
      Some("apple"),
      None,
      Some("banana"),
      None,
      Some("cherry")
    ).toDF("fruit")

    // Test default null ordering
    val sortedAsc = nullData.orderBy(col("fruit").asc).collect()
    val sortedDesc = nullData.orderBy(col("fruit").desc).collect()
    
    println("=== Null Ordering Baseline (Spark 2.4) ===")
    println("Ascending order:")
    sortedAsc.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    println("Descending order:")
    sortedDesc.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    
    // Capture null positions for comparison
    val nullsFirstInAsc = sortedAsc.take(2).forall(_.getString(0) == null)
    val nullsLastInDesc = sortedDesc.takeRight(2).forall(_.getString(0) == null)
    
    println(s"Nulls first in ASC: $nullsFirstInAsc")
    println(s"Nulls last in DESC: $nullsLastInDesc")
  }

  test("Decimal precision behavior should be consistent") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test decimal operations that might change behavior
    val decimalData = Seq(
      (BigDecimal("123.456789012345678901234567890"), "High precision"),
      (BigDecimal("1.0"), "Simple decimal"),
      (BigDecimal("0.0"), "Zero"),
      (BigDecimal("999999999999999999.999999999999999999"), "Large number")
    ).toDF("decimal_value", "description")

    val processedDecimals = decimalData
      .withColumn("divided_by_zero", col("decimal_value") / lit(0))
      .withColumn("precision_test", col("decimal_value") * lit(1.000000000000001))

    val results = processedDecimals.collect()
    
    println("=== Decimal Precision Baseline (Spark 2.4) ===")
    results.foreach { row =>
      println(s"Original: ${row.getDecimal(0)}, Description: ${row.getString(1)}")
      println(s"  Divided by zero: ${row.get(2)}")
      println(s"  Precision test: ${row.get(3)}")
    }
  }

  test("JSON schema inference should be consistent") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test JSON parsing with the actual Nest schema used in the application
    val sampleNestJson = """
    {
      "devices": {
        "thermostats": {
          "device1": {
            "device_id": "test_device_1",
            "locale": "en-US",
            "software_version": "5.9.3",
            "structure_id": "structure_1",
            "where_name": "Living Room",
            "last_connection": "2019-03-10T10:30:00.000Z",
            "is_online": true,
            "can_cool": true,
            "can_heat": true,
            "is_using_emergency_heat": false,
            "has_fan": true,
            "fan_timer_active": false,
            "fan_timer_timeout": "2019-03-10T11:00:00.000Z",
            "temperature_scale": "F",
            "target_temperature_f": 72.5,
            "target_temperature_high_f": 75.0,
            "target_temperature_low_f": 70.0,
            "eco_temperature_high_f": 78.0,
            "eco_temperature_low_f": 65.0,
            "away_temperature_high_f": 80.0,
            "away_temperature_low_f": 60.0,
            "hvac_mode": "heat-cool",
            "humidity": 45,
            "hvac_state": "heating",
            "is_locked": "false",
            "locked_temp_min_f": 65.0,
            "locked_temp_max_f": 80.0
          }
        }
      }
    }
    """

    val jsonDF = Seq(sampleNestJson).toDF("json_data")
    
    // Parse using the defined schema
    val parsedWithSchema = jsonDF
      .select(from_json(col("json_data"), JsonSchemas.NEST_SCHEMA).alias("parsed"))
      .select("parsed.devices")

    // Parse without schema (schema inference)
    val parsedWithInference = jsonDF
      .select(from_json(col("json_data"), schema_of_json(lit(sampleNestJson))).alias("parsed"))
      .select("parsed.devices")

    println("=== JSON Schema Processing Baseline (Spark 2.4) ===")
    println("Schema with predefined structure:")
    parsedWithSchema.printSchema()
    parsedWithSchema.show(false)
    
    println("Schema with inference:")
    parsedWithInference.printSchema()
    parsedWithInference.show(false)
    
    // Verify both approaches work
    assert(parsedWithSchema.count() == 1)
    assert(parsedWithInference.count() == 1)
  }

  test("Streaming compatibility should be maintained") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test basic streaming operations that are used in the application
    val streamingDF = spark
      .readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .withColumn("processed_timestamp", current_timestamp())
      .withColumn("json_data", to_json(struct(col("timestamp"), col("value"))))

    // Test the transformations used in the actual application
    val transformedDF = streamingDF
      .select(
        col("timestamp"),
        from_json(col("json_data"), 
          StructType(Seq(
            StructField("timestamp", LongType),
            StructField("value", LongType)
          ))
        ).alias("parsed")
      )
      .select("timestamp", "parsed.*")

    // Verify the query can be created (don't start it in tests)
    val query = transformedDF.writeStream
      .format("memory")
      .queryName("migration_test")
      .outputMode("append")

    println("=== Streaming Query Baseline (Spark 2.4) ===")
    println("Query created successfully")
    println(s"Schema: ${transformedDF.schema}")
    
    // Just verify the query can be built
    assert(query != null)
  }

  // Methods for baseline capture
  def testTimestampParsing(): Unit = {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test various timestamp formats that might behave differently in Spark 3.0
    val timestampData = Seq(
      ("2019-03-10T10:30:00", "ISO format"),
      ("2019-03-10 10:30:00", "SQL format"),
      ("1552210200000", "Unix milliseconds"),
      ("1552210200", "Unix seconds"),
      ("invalid_timestamp", "Invalid format")
    ).toDF("timestamp_str", "format_type")

    // Test to_timestamp function behavior
    val parsedTimestamps = timestampData
      .withColumn("parsed_timestamp", to_timestamp(col("timestamp_str")))
      .withColumn("parsed_timestamp_format", to_timestamp(col("timestamp_str"), "yyyy-MM-dd HH:mm:ss"))

    val results = parsedTimestamps.collect()
    
    // Capture baseline behavior for comparison after migration
    println("=== Timestamp Parsing Baseline (Spark 2.4) ===")
    results.foreach { row =>
      println(s"Input: ${row.getString(0)}, Type: ${row.getString(1)}, " +
        s"Parsed: ${row.getTimestamp(2)}, Formatted: ${row.getTimestamp(3)}")
    }
  }

  def testNullOrdering(): Unit = {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val nullData = Seq(
      Some("apple"),
      None,
      Some("banana"),
      None,
      Some("cherry")
    ).toDF("value")

    val ascResults = nullData.orderBy(col("value").asc).collect()
    val descResults = nullData.orderBy(col("value").desc).collect()
    
    println("=== Null Ordering Baseline (Spark 2.4) ===")
    println("Ascending order:")
    ascResults.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    
    println("Descending order:")
    descResults.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    
    // Check null positioning
    val nullsFirstInAsc = ascResults.take(2).forall(_.getString(0) == null)
    val nullsLastInDesc = descResults.takeRight(2).forall(_.getString(0) == null)
    
    println(s"Nulls first in ASC: $nullsFirstInAsc")
    println(s"Nulls last in DESC: $nullsLastInDesc")
  }

  def testDecimalPrecision(): Unit = {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test decimal operations that might change behavior
    val decimalData = Seq(
      (BigDecimal("123.456789012345678901234567890"), "High precision"),
      (BigDecimal("1.0"), "Simple decimal"),
      (BigDecimal("0.0"), "Zero"),
      (BigDecimal("999999999999999999.999999999999999999"), "Large number")
    ).toDF("decimal_value", "description")

    val processedDecimals = decimalData
      .withColumn("divided_by_zero", col("decimal_value") / lit(0))
      .withColumn("precision_test", col("decimal_value") * lit(1.000000000000001))

    val results = processedDecimals.collect()
    
    println("=== Decimal Precision Baseline (Spark 2.4) ===")
    results.foreach { row =>
      println(s"Original: ${row.getDecimal(0)}, Description: ${row.getString(1)}")
      println(s"  Divided by zero: ${row.get(2)}")
      println(s"  Precision test: ${row.get(3)}")
    }
  }

  def testJsonSchemaInference(): Unit = {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test JSON parsing with the actual Nest schema used in the application
    val sampleNestJson = """
    {
      "devices": {
        "thermostats": {
          "device1": {
            "device_id": "test_device_1",
            "locale": "en-US",
            "software_version": "5.9.3",
            "structure_id": "test_structure",
            "where_name": "Living Room",
            "last_connection": "2019-03-10T10:30:00.000Z",
            "is_online": true,
            "can_cool": true,
            "can_heat": true,
            "is_using_emergency_heat": false,
            "has_fan": true,
            "fan_timer_active": false,
            "fan_timer_timeout": "2019-03-10T10:30:00.000Z",
            "temperature_scale": "F",
            "target_temperature_f": 72.0,
            "target_temperature_high_f": 75.0,
            "target_temperature_low_f": 68.0,
            "eco_temperature_high_f": 78.0,
            "eco_temperature_low_f": 65.0,
            "away_temperature_high_f": 80.0,
            "away_temperature_low_f": 60.0,
            "hvac_mode": "heat-cool",
            "humidity": 45,
            "hvac_state": "off",
            "is_locked": "false",
            "locked_temp_min_f": 65.0,
            "locked_temp_max_f": 80.0
          }
        },
        "smoke_co_alarms": {
          "device2": {
            "device_id": "test_smoke_1",
            "locale": "en-US",
            "software_version": "1.0.3",
            "structure_id": "test_structure",
            "where_name": "Kitchen",
            "last_connection": "2019-03-10T10:30:00.000Z",
            "is_online": true,
            "battery_health": "ok",
            "co_alarm_state": "ok",
            "smoke_alarm_state": "ok",
            "is_manual_test_active": false,
            "last_manual_test_time": "2019-03-01T10:30:00.000Z",
            "ui_color_state": "green"
          }
        },
        "cameras": {
          "device3": {
            "device_id": "test_camera_1",
            "software_version": "4.0",
            "structure_id": "test_structure",
            "where_name": "Front Door",
            "is_online": true
          }
        }
      }
    }
    """
    
    // Test with predefined schema (as used in the application)
    val parsedWithSchema = spark.read
      .schema(JsonSchemas.NEST_SCHEMA)
      .json(Seq(sampleNestJson).toDS())
    
    println("=== JSON Schema Processing Baseline (Spark 2.4) ===")
    println("Schema with predefined structure:")
    parsedWithSchema.printSchema()
    
    // Test with schema inference
    val parsedWithInference = spark.read.json(Seq(sampleNestJson).toDS())
    println("Schema with inference:")
    parsedWithInference.printSchema()
    
    // Basic validation
    assert(parsedWithSchema.count() == 1)
    assert(parsedWithInference.count() == 1)
  }

  def testStreamingCompatibility(): Unit = {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    // Test basic streaming operations that are used in the application
    println("=== Streaming Compatibility Baseline (Spark 2.4) ===")
    
    // Test that we can create streaming DataFrames (even if we don't actually stream)
    val streamingDF = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
    
    val processedStream = streamingDF
      .withColumn("doubled_value", col("value") * 2)
      .withColumn("timestamp_formatted", date_format(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
    
    // Verify the schema is as expected
    println("Streaming schema:")
    processedStream.printSchema()
    
    // Test that we can write to memory sink (for testing)
    val query = processedStream.writeStream
      .format("memory")
      .queryName("test_stream")
      .outputMode("append")
      .start()
    
    // Let it run briefly then stop
    Thread.sleep(2000)
    query.stop()
    
    // Verify we got some data
    val results = spark.sql("SELECT * FROM test_stream").collect()
    println(s"Streaming test produced ${results.length} rows")
  }
}