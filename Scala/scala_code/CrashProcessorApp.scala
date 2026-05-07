package com.nyc.crash.processor

import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import com.typesafe.config.ConfigFactory

object CrashProcessorApp {
  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()

    // Инициализация SparkSession
    val spark = SparkSession.builder()
      .appName(config.getString("app.spark.app.name"))
      .getOrCreate()

    import spark.implicits._

    // Чтение данных из Kafka
    val kafkaStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.getString("app.kafka.bootstrap.servers"))
      .option("subscribe", config.getString("app.kafka.topic"))
      .option("startingOffsets", "latest")
      .load()

    // Парсинг JSON из Kafka (предполагаем, что данные в JSON формате)
    val parsedData = kafkaStream
      .select(from_json(col("value").cast("string"), crashSchema).as("data"))
      .select("data.*")

    // Сохранение сырых данных в файловую систему с партицированием по дате
    val rawDataQuery = parsedData.writeStream
      .format("json")
      .option("path", config.getString("app.output.file.path"))
      .option("checkpointLocation", "/tmp/checkpoint/raw")
      .partitionBy("crash_date", "crash_hour")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(config.getInt("app.spark.batch.interval") + " seconds"))
      .start()

    // Агрегация данных по пострадавшим
    val injuredMetrics = parsedData
      .withWatermark("crash_timestamp", "1 hour")
      .groupBy(window($"crash_timestamp", s"${config.getInt("app.spark.batch.interval")} seconds"))
      .agg(
        sum("number_of_persons_injured").as("count_injured"),
        sum("number_of_pedestrians_injured").as("count_pedestrians_injured"),
        sum("number_of_cyclist_injured").as("count_cyclist_injured"),
        sum("number_of_motorist_injured").as("count_motorist_injured")
      )
      .select(
        col("window.end").as("timestamp"),
        col("count_injured"),
        col("count_pedestrians_injured"),
        col("count_cyclist_injured"),
        col("count_motorist_injured")
      )

    // Запись метрик по пострадавшим в PostgreSQL
    val injuredQuery = injuredMetrics.writeStream
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        batchDF.write
          .format("jdbc")
          .option("url", config.getString("app.postgres.url"))
          .option("dbtable", "injured")
          .option("user", config.getString("app.postgres.user"))
          .option("password", config.getString("app.postgres.password"))
          .mode("append")
          .save()
      }
      .outputMode("update")
      .trigger(Trigger.ProcessingTime(config.getInt("app.spark.batch.interval") + " seconds"))
      .start()

    // Топ-20 почтовых индексов
    val topZipCodes = parsedData
      .withWatermark("crash_timestamp