import os 

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, col, count, from_json, round as sql_round, to_timestamp, window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("air_quality_index", IntegerType()),
    StructField("timestamp", StringType()),
])

def parse_readings(raw: DataFrame) -> DataFrame:
    """Convierte el JSON de kafka en columnas y descarta registros invaliidos."""
    return(raw
           .select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
           .select("d.*")
           .withColumn("event_time", to_timestamp(col("timestamp")))
           .dropna(subset=["sensor_id", "temperature", "air_quality_index", "event_time"]))

def aggregate_windows(readings: DataFrame, duration: str, watermark: str) -> DataFrame:
    return (readings
            .withWatermark("event_time", watermark)
            .groupBy(window(col("event_time"), duration), col("sensor_id"))
            .agg(sql_round(avg("temperature"), 2).alias("avg_temperature"),
                 sql_round(avg("air_quality_index"), 2).alias("avg_air_quality_index"),
                 count("*").alias("readings"))
            .select(col("window.start").alias("window_start"),
                    col("window.end").alias("window_end"),
                    "sensor_id", "avg_temperature", "avg_air_quality_index", "readings"))

def print_batch(batch: DataFrame, batch_id: int) -> None:
    if batch.isEmpty():
        return
    print(f"=== Micro-batch {batch_id} ===", flush=True)
    batch.orderBy("window_start", "sensor_id").show(100, truncate=False)

def main() -> None:
    spark = (SparkSession.builder
             .appName("urban-sensors-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
           .option("subscribe", os.environ["KAFKA_TOPIC"])
           .option("startingOffsets", os.getenv("SPARK_STARTING_OFFSETS", "latest"))
           #El kafka de laboratorio es efimero: si se recrea, no detener job
           .option("failOnDataLoss", "false")
           .load())

    result = aggregate_windows(parse_readings(raw),
                               os.getenv("SPARK_WINDOW_DURATION", "1 minute"),
                               os.getenv("SPARK_WATERMARK_DELAY", "30 seconds"))

    (result.writeStream
         .outputMode(os.getenv("SPARK_OUTPUT_MODE", "update"))
         .foreachBatch(print_batch)
         .option("checkpointLocation", os.environ["SPARK_CHECKPOINT_LOCATION"])
         .trigger(processingTime=os.getenv("SPARK_TRIGGER_INTERVAL", "15 seconds"))
         .start()
         .awaitTermination())


if __name__ == "__main__":
    main()