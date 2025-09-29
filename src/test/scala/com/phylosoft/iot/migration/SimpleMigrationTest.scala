package com.phylosoft.iot.migration

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

class SimpleMigrationTest extends AnyFunSuite with BeforeAndAfterAll {

  var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("Simple Migration Test")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
      .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  test("Basic DataFrame operations work with Spark 3.0") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val data = Seq(
      ("apple", 1),
      ("banana", 2),
      ("cherry", 3)
    ).toDF("fruit", "count")
    
    val result = data.select(col("fruit"), col("count") * 2 as "doubled").collect()
    
    assert(result.length == 3)
    assert(result(0).getString(0) == "apple")
    assert(result(0).getInt(1) == 2)
    
    println("✓ Basic DataFrame operations working")
  }

  test("Null handling behavior") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val nullData = Seq(
      Some("apple"),
      None,
      Some("banana")
    ).toDF("value")

    val ascResults = nullData.orderBy(col("value").asc).collect()
    val descResults = nullData.orderBy(col("value").desc).collect()
    
    println("=== Null Ordering Test (Spark 3.0) ===")
    println("Ascending order:")
    ascResults.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    
    println("Descending order:")
    descResults.foreach(row => println(s"  ${Option(row.getString(0)).getOrElse("NULL")}"))
    
    // In Spark 3.0, nulls should be last by default in both ASC and DESC
    val nullsLastInAsc = ascResults.last.getString(0) == null
    val nullsLastInDesc = descResults.last.getString(0) == null
    
    println(s"Nulls last in ASC: $nullsLastInAsc")
    println(s"Nulls last in DESC: $nullsLastInDesc")
    
    assert(nullsLastInAsc, "Nulls should be last in ASC order in Spark 3.0")
    assert(nullsLastInDesc, "Nulls should be last in DESC order in Spark 3.0")
  }

  test("Division by zero behavior") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val data = Seq(
      (10.0, 2.0),
      (10.0, 0.0),
      (0.0, 0.0)
    ).toDF("numerator", "denominator")

    val results = data
      .withColumn("division_result", col("numerator") / col("denominator"))
      .collect()
    
    println("=== Division by Zero Test (Spark 3.0) ===")
    results.foreach { row =>
      val num = row.getDouble(0)
      val den = row.getDouble(1)
      val result = row.get(2)
      println(s"$num / $den = $result")
    }
    
    // In Spark 3.0, division by zero should return null (not infinity)
    val divByZeroResult = results(1).get(2)
    assert(divByZeroResult == null, "Division by zero should return null in Spark 3.0")
    
    println("✓ Division by zero returns null as expected")
  }

  test("JSON parsing works") {
    val sparkImplicits = spark.implicits
    import sparkImplicits._
    
    val jsonData = Seq(
      """{"name": "John", "age": 30}""",
      """{"name": "Jane", "age": 25}"""
    ).toDF("json_string")

    val jsonSchema = StructType(Seq(
      StructField("name", StringType, true),
      StructField("age", IntegerType, true)
    ))
    
    val parsed = jsonData
      .select(from_json(col("json_string"), jsonSchema).alias("parsed"))
      .select("parsed.*")
      .collect()
    
    assert(parsed.length == 2)
    assert(parsed(0).getString(0) == "John")
    assert(parsed(0).getInt(1) == 30)
    
    println("✓ JSON parsing working correctly")
  }

  test("Streaming DataFrame creation works") {
    // Just test that we can create streaming DataFrames without errors
    val streamingDF = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
    
    val processedStream = streamingDF
      .withColumn("doubled_value", col("value") * 2)
    
    // Verify the schema is as expected
    val schema = processedStream.schema
    assert(schema.fieldNames.contains("timestamp"))
    assert(schema.fieldNames.contains("value"))
    assert(schema.fieldNames.contains("doubled_value"))
    
    println("✓ Streaming DataFrame creation working")
  }
}