package com.phylosoft.iot

import java.io.File

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

/**
  * Created by Andrew Kuzmin on 3/10/2019.
  */
trait SparkSessionConfiguration {

  val settings: Traversable[(String, String)]

  // warehouseLocation points to the default location for managed databases and tables
  private val warehouseLocation = "file:///" + new File("spark-warehouse").getAbsolutePath.toString

  // Migration: Updated setAll to use Iterable instead of Traversable (deprecated in Spark 3.0)
  private lazy val conf = new SparkConf()
    .set("spark.sql.warehouse.dir", warehouseLocation)
    .set("spark.sql.session.timeZone", "UTC")
//    .set("spark.sql.shuffle.partitions", "4") // keep the size of shuffles small
    .set("spark.sql.cbo.enabled", "true")
    .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .set("spark.kryoserializer.buffer", "24")
    .setAll(settings.toIterable)

  implicit lazy val spark: SparkSession = SparkSession.builder
    .config(conf)
//    .enableHiveSupport()
    .getOrCreate()

}