import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object ClimateWatch {
  // CSV columns: time, temperature_2m_max, temperature_2m_min, precipitation_sum
  def run(inputPath: String, mongoUri: String = "mongodb://127.0.0.1:27017"): Unit = {
    val spark = SparkSession.builder()
      .appName("ClimateWatch Weather Analyzer")
      .config("spark.mongodb.write.connection.uri", mongoUri)
      .config("spark.mongodb.read.connection.uri", mongoUri)
      .getOrCreate()

    val dbName = "climatewatch"

    val schema = StructType(Seq(
      StructField("time", StringType),
      StructField("temperature_2m_max", DoubleType),
      StructField("temperature_2m_min", DoubleType),
      StructField("precipitation_sum", DoubleType)
    ))

    val weather = spark.read.option("header", "true").schema(schema).csv(inputPath)
      .withColumn("date", to_date(col("time")))
      .withColumn("year", year(col("date")))
      .withColumn("month", month(col("date")))
      .withColumn("mean_temp", (col("temperature_2m_max") + col("temperature_2m_min")) / 2.0)
      .filter(col("date").isNotNull && col("mean_temp").isNotNull)

    println("CLIMATEWATCH DATA SUMMARY")
    weather.describe("mean_temp", "precipitation_sum").show()

    // 1. Monthly averages -> "monthly" collection
    val monthly = weather.groupBy("year", "month")
      .agg(
        round(avg("mean_temp"), 2).as("avg_temperature"),
        round(avg("precipitation_sum"), 2).as("avg_daily_precipitation"),
        count(lit(1)).as("days")
      )
      .orderBy("year", "month")

    monthly.show(36, false)
    monthly.write.format("mongodb")
      .mode("overwrite")
      .option("database", dbName)
      .option("collection", "monthly")
      .save()

    // 2. Seasonal stats -> "seasonal" collection
    // Note: Updated Summer to months 3,4,5 so it isn't overlapped by Monsoon (6,7,8,9)
    val seasonal = weather.withColumn("season",
      when(col("month").isin(6, 7, 8, 9), "Monsoon")
        .when(col("month").isin(3, 4, 5), "Summer")
        .when(col("month").isin(12, 1, 2), "Winter")
        .otherwise("Other")
    )
      .groupBy("year", "season")
      .agg(
        round(avg("mean_temp"), 2).as("avg_temperature"),
        round(sum("precipitation_sum"), 2).as("total_precipitation")
      )

    seasonal.show(30, false)
    seasonal.write.format("mongodb")
      .mode("overwrite")
      .option("database", dbName)
      .option("collection", "seasonal")
      .save()

    // 3. Temperature anomalies -> "anomalies" collection
    val baseline = weather.groupBy("year").agg(avg("mean_temp").as("year_mean"))
    val anomalies = weather.join(baseline, Seq("year"))
      .withColumn("temperature_anomaly", round(col("mean_temp") - col("year_mean"), 2))
      .select("date", "year", "month", "mean_temp", "year_mean", "temperature_anomaly")

    anomalies.write.format("mongodb")
      .mode("overwrite")
      .option("database", dbName)
      .option("collection", "anomalies")
      .save()

    // 4. Overall summary -> "summary" collection
    val summary = weather.agg(
      round(avg("mean_temp"), 2).as("overall_mean_temperature"),
      max("temperature_2m_max").as("highest_max_temperature"),
      min("temperature_2m_min").as("lowest_min_temperature"),
      round(sum("precipitation_sum"), 2).as("total_precipitation"),
      count(lit(1)).as("record_count")
    )

    summary.write.format("mongodb")
      .mode("overwrite")
      .option("database", dbName)
      .option("collection", "summary")
      .save()

    println(s"ClimateWatch outputs saved to MongoDB database: $dbName")
    spark.stop()
  }
}
