"""Spark Structured Streaming job: Kafka -> cleaning -> PostgreSQL warehouse.

Run with the docker-compose stack up:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,\
org.postgresql:postgresql:42.7.3 src/spark_streaming_job.py

Design notes (interview talking points):
- Event-time processing with a 10-minute watermark: late events beyond the
  watermark are dropped so state does not grow forever.
- Deduplication on event_id inside the watermark window.
- foreachBatch + JDBC upsert (ON CONFLICT) gives an exactly-once *effect*
  in Postgres even though Kafka delivery is at-least-once.
- Checkpointing on disk makes the job recoverable after a crash.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "raw_business_events"
JDBC_URL = "jdbc:postgresql://localhost:5432/warehouse"
JDBC_PROPS = {"user": "etl", "password": "etl", "driver": "org.postgresql.Driver"}

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("event_type", StringType()),
    StructField("customer_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("event_time", StringType()),
])


def write_batch(batch_df, _batch_id):
    """Idempotent write: staging table + INSERT ... ON CONFLICT DO NOTHING."""
    if batch_df.isEmpty():
        return
    batch_df.write.jdbc(JDBC_URL, "staging_events", mode="overwrite", properties=JDBC_PROPS)
    # The merge itself runs in Postgres (see sql/schema.sql: merge_staging_events()).
    import psycopg2
    conn = psycopg2.connect(dbname="warehouse", user="etl", password="etl", host="localhost")
    with conn, conn.cursor() as cur:
        cur.execute("SELECT merge_staging_events()")
    conn.close()


def main() -> None:
    spark = SparkSession.builder.appName("realtime-etl").getOrCreate()

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "latest")
           .load())

    events = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
              .select("e.*")
              .withColumn("event_time", F.to_timestamp("event_time"))
              .withColumn("source", F.lower(F.trim("source")))
              .withColumn("currency", F.upper(F.trim("currency")))
              .withColumn("amount", F.when(F.col("event_type") == "refund_issued",
                                           -F.col("amount")).otherwise(F.col("amount")))
              .filter(F.col("event_id").isNotNull()
                      & F.col("customer_id").isNotNull()
                      & (F.col("amount") != 0))
              .withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["event_id"]))

    query = (events.writeStream
             .foreachBatch(write_batch)
             .option("checkpointLocation", "/tmp/etl-checkpoint")
             .trigger(processingTime="10 seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
