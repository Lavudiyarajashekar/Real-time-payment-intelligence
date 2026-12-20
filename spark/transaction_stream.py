import os
import signal

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)


# -------------------------------------------------------------------
# Configuration
# -------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TRANSACTION_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "transactions.raw")

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_ROOT", "checkpoints")
CHECKPOINT_PATH = f"{CHECKPOINT_ROOT}/transaction_console"


# -------------------------------------------------------------------
# Transaction schema
# -------------------------------------------------------------------

transaction_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("run_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("device_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_version", IntegerType(), True),
])


# -------------------------------------------------------------------
# Create Spark session
# -------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("PaymentTransactionStream")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "6")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)


spark.sparkContext.setLogLevel("WARN")


print("=" * 80)
print("PAYMENT TRANSACTION SPARK STREAM")
print("=" * 80)
print(f"Kafka bootstrap servers : {KAFKA_BOOTSTRAP_SERVERS}")
print(f"Kafka topic             : {TRANSACTION_TOPIC}")
print(f"Checkpoint location     : {CHECKPOINT_PATH}")
print("=" * 80)


# -------------------------------------------------------------------
# Read from Kafka
# -------------------------------------------------------------------

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option(
        "subscribe",
        TRANSACTION_TOPIC
    )
    .option(
        "startingOffsets",
        "earliest"
    )
    .option(
        "failOnDataLoss",
        "true"
    )
    .load()
)


# -------------------------------------------------------------------
# Kafka sends key/value as binary.
#
# Convert them to strings while preserving useful Kafka metadata.
# -------------------------------------------------------------------

raw_transactions_df = kafka_df.select(
    col("key").cast("string").alias("kafka_key"),

    col("value").cast("string").alias("raw_payload"),

    col("topic"),
    col("partition"),
    col("offset"),

    col("timestamp").alias("kafka_timestamp")
)


# -------------------------------------------------------------------
# Parse JSON payload using explicit transaction schema
# -------------------------------------------------------------------

parsed_transactions_df = (
    raw_transactions_df
    .withColumn(
        "transaction",
        from_json(
            col("raw_payload"),
            transaction_schema
        )
    )
)


# -------------------------------------------------------------------
# Flatten parsed JSON fields
# -------------------------------------------------------------------

output_df = parsed_transactions_df.select(
    "kafka_key",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "raw_payload",
    "transaction.*"
)


# -------------------------------------------------------------------
# Console sink
# -------------------------------------------------------------------

query = (
    output_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("numRows", 50)
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(processingTime="5 seconds")
    .start()
)


print("\nSpark Structured Streaming query started.")
print("Waiting for Kafka transactions...")
print("Press CTRL+C to stop.\n")


def handle_interrupt(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGINT, handle_interrupt)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nShutdown requested.")
finally:
    if query.isActive:
        query.stop()
    spark.stop()
    print("Spark stopped cleanly.")