import os
import signal

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    current_timestamp,
    to_json,
    struct,
    lit,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType,
)


# ================================================================
# Configuration
# ================================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

INPUT_TOPIC = os.getenv("KAFKA_TOPIC_VALID", "transactions.valid")

DEDUPED_TOPIC = os.getenv("KAFKA_TOPIC_DEDUPED", "transactions.deduped")
LATE_TOPIC = os.getenv("KAFKA_TOPIC_LATE", "transactions.late")

WATERMARK_DELAY = os.getenv("SPARK_WATERMARK_DELAY", "15 minutes")

MAX_REALTIME_LATENESS_SECONDS = int(
    os.getenv("SPARK_MAX_REALTIME_LATENESS_SECONDS", str(15 * 60))
)

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_ROOT", "checkpoints")

DEDUP_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/stateful/deduped"
)

LATE_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/stateful/late"
)


# ================================================================
# Schema of transactions.valid
# ================================================================
#
# Remember:
#
# validation_stream.py changed event_time into a real Spark
# timestamp, but then to_json() serialized it back into JSON.
#
# Kafka stores bytes/JSON, not Spark TimestampType.
#
# Therefore we read event_time as StringType again and convert
# it back after parsing.
#
# ================================================================

valid_transaction_schema = StructType([

    StructField(
        "transaction_id",
        StringType(),
        True
    ),

    StructField(
        "run_id",
        StringType(),
        True
    ),

    StructField(
        "customer_id",
        StringType(),
        True
    ),

    StructField(
        "merchant_id",
        StringType(),
        True
    ),

    StructField(
        "amount",
        DoubleType(),
        True
    ),

    StructField(
        "currency",
        StringType(),
        True
    ),

    StructField(
        "latitude",
        DoubleType(),
        True
    ),

    StructField(
        "longitude",
        DoubleType(),
        True
    ),

    StructField(
        "device_id",
        StringType(),
        True
    ),

    StructField(
        "event_time",
        StringType(),
        True
    ),

    StructField(
        "event_version",
        IntegerType(),
        True
    ),

    # ------------------------------------------------------------
    # Lineage from transactions.raw
    # ------------------------------------------------------------

    StructField(
        "source_topic",
        StringType(),
        True
    ),

    StructField(
        "source_partition",
        IntegerType(),
        True
    ),

    StructField(
        "source_offset",
        LongType(),
        True
    ),

    StructField(
        "source_kafka_timestamp",
        StringType(),
        True
    ),

    StructField(
        "validated_at",
        StringType(),
        True
    ),
])


# ================================================================
# Spark Session
# ================================================================

spark = (
    SparkSession.builder

    .appName(
        "PaymentStatefulProcessing"
    )

    .master(
        "local[2]"
    )

    .config(
        "spark.sql.shuffle.partitions",
        "6"
    )

    .config(
        "spark.sql.session.timeZone",
        "UTC"
    )

    .getOrCreate()
)


spark.sparkContext.setLogLevel(
    "WARN"
)


print("=" * 80)
print("PAYMENT STATEFUL PROCESSING PIPELINE")
print("=" * 80)

print(
    f"Input topic          : "
    f"{INPUT_TOPIC}"
)

print(
    f"Deduplicated topic   : "
    f"{DEDUPED_TOPIC}"
)

print(
    f"Late-event topic     : "
    f"{LATE_TOPIC}"
)

print(
    f"Watermark            : "
    f"{WATERMARK_DELAY}"
)

print(
    "Arrival lateness SLA : "
    f"{MAX_REALTIME_LATENESS_SECONDS} seconds"
)

print("=" * 80)


# ================================================================
# Read transactions.valid
# ================================================================

kafka_df = (
    spark.readStream

    .format(
        "kafka"
    )

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "subscribe",
        INPUT_TOPIC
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


# ================================================================
# Extract Kafka metadata
# ================================================================

raw_df = kafka_df.select(

    col("key")
    .cast("string")
    .alias("kafka_key"),

    col("value")
    .cast("string")
    .alias("raw_payload"),

    col("topic")
    .alias("validation_topic"),

    col("partition")
    .alias("validation_partition"),

    col("offset")
    .alias("validation_offset"),

    col("timestamp")
    .alias("validation_kafka_timestamp"),
)


# ================================================================
# Parse valid transaction JSON
# ================================================================

parsed_df = (
    raw_df

    .withColumn(

        "transaction",

        from_json(
            col("raw_payload"),
            valid_transaction_schema
        )
    )

    .select(
        "kafka_key",
        "validation_topic",
        "validation_partition",
        "validation_offset",
        "validation_kafka_timestamp",
        "transaction.*"
    )
)


# ================================================================
# Convert event_time into Spark TimestampType again
# ================================================================

timed_df = (

    parsed_df

    .withColumn(
        "event_timestamp",
        to_timestamp(
            col("event_time")
        )
    )

    .withColumn(
        "processing_timestamp",
        current_timestamp()
    )
)


# ================================================================
# Calculate arrival lateness
# ================================================================
#
# Casting timestamps to long gives epoch seconds.
#
# Example:
#
# processing = 12:30
# event      = 12:20
#
# lateness = 600 seconds
#
# ================================================================

timed_df = timed_df.withColumn(

    "arrival_lag_seconds",

    col(
        "processing_timestamp"
    ).cast("long")

    -

    col(
        "event_timestamp"
    ).cast("long")
)


# ================================================================
# Split real-time eligible vs excessively late events
# ================================================================

late_df = timed_df.filter(

    col("arrival_lag_seconds")
    >
    MAX_REALTIME_LATENESS_SECONDS
)


realtime_df = timed_df.filter(

    col("arrival_lag_seconds")
    <=
    MAX_REALTIME_LATENESS_SECONDS
)


# ================================================================
# WATERMARK + STATEFUL DEDUPLICATION
# ================================================================
#
# Spark maintains transaction IDs in its State Store.
#
# transaction_id = TX123
#
# First occurrence:
#
# TX123
#   ↓
# not found in state
#   ↓
# emit TX123
#   ↓
# state:
# TX123 = seen
#
#
# Second occurrence:
#
# TX123
#   ↓
# found in state
#   ↓
# DROP
#
#
# Watermark prevents state from growing forever.
#
# ================================================================

deduped_df = (

    realtime_df

    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )

    .dropDuplicatesWithinWatermark(
        [
            "transaction_id"
        ]
    )
)


# ================================================================
# Serialize deduplicated events for Kafka
# ================================================================

deduped_kafka_df = deduped_df.select(

    col("customer_id")
    .cast("string")
    .alias("key"),


    to_json(

        struct(

            # Transaction
            col("transaction_id"),
            col("run_id"),
            col("customer_id"),
            col("merchant_id"),
            col("amount"),
            col("currency"),
            col("latitude"),
            col("longitude"),
            col("device_id"),

            col("event_timestamp")
            .alias("event_time"),

            col("event_version"),


            # Arrival metrics
            col("processing_timestamp"),

            col("arrival_lag_seconds"),


            # Original RAW lineage
            col("source_topic"),
            col("source_partition"),
            col("source_offset"),
            col("source_kafka_timestamp"),


            # Validation-stage lineage
            col("validation_topic"),
            col("validation_partition"),
            col("validation_offset"),
            col("validation_kafka_timestamp"),


            # Processing metadata
            lit(
                "STATEFUL_DEDUPLICATION"
            ).alias(
                "pipeline_stage"
            ),

            lit(
                WATERMARK_DELAY
            ).alias(
                "watermark_policy"
            )

        ),

        {
            "timestampFormat":
            "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
        }

    ).alias(
        "value"
    )
)


# ================================================================
# Create late-event records
# ================================================================

late_kafka_df = late_df.select(

    col("transaction_id")
    .cast("string")
    .alias("key"),


    to_json(

        struct(

            # Transaction identity
            col("transaction_id"),
            col("run_id"),
            col("customer_id"),
            col("merchant_id"),

            col("amount"),
            col("currency"),


            # Timing
            col("event_timestamp")
            .alias("event_time"),

            col("processing_timestamp"),

            col("arrival_lag_seconds"),


            # Reason
            lit(
                "ARRIVAL_LATENESS_THRESHOLD_EXCEEDED"
            ).alias(
                "late_reason"
            ),

            lit(
                MAX_REALTIME_LATENESS_SECONDS
            ).alias(
                "allowed_lateness_seconds"
            ),

            lit(
                True
            ).alias(
                "historical_reprocessing_eligible"
            ),


            # Original Kafka lineage
            col("source_topic"),
            col("source_partition"),
            col("source_offset"),


            # Validation topic lineage
            col("validation_topic"),
            col("validation_partition"),
            col("validation_offset"),

        ),

        {
            "timestampFormat":
            "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
        }

    ).alias(
        "value"
    )
)


# ================================================================
# Write deduplicated events
# ================================================================

dedup_query = (

    deduped_kafka_df

    .writeStream

    .queryName(
        "transaction-stateful-deduplication"
    )

    .format(
        "kafka"
    )

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "topic",
        DEDUPED_TOPIC
    )

    .option(
        "kafka.acks",
        "all"
    )

    .option(
        "checkpointLocation",
        DEDUP_CHECKPOINT
    )

    .outputMode(
        "append"
    )

    .trigger(
        processingTime="5 seconds"
    )

    .start()
)


# ================================================================
# Write late transactions
# ================================================================

late_query = (

    late_kafka_df

    .writeStream

    .queryName(
        "late-transaction-writer"
    )

    .format(
        "kafka"
    )

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "topic",
        LATE_TOPIC
    )

    .option(
        "kafka.acks",
        "all"
    )

    .option(
        "checkpointLocation",
        LATE_CHECKPOINT
    )

    .outputMode(
        "append"
    )

    .trigger(
        processingTime="5 seconds"
    )

    .start()
)


print()
print("Stateful pipeline started.")
print()

print(
    f"Real-time unique transactions "
    f"-> {DEDUPED_TOPIC}"
)

print(
    f"Excessively late transactions "
    f"-> {LATE_TOPIC}"
)

print()
print("Press CTRL+C to stop.")


# ================================================================
# Graceful shutdown
# ================================================================

def handle_interrupt(
    signum,
    frame
):
    raise KeyboardInterrupt


signal.signal(
    signal.SIGINT,
    handle_interrupt
)


try:

    spark.streams.awaitAnyTermination()


except KeyboardInterrupt:

    print(
        "\nShutdown requested."
    )


finally:

    print(
        "Stopping stateful queries..."
    )

    for query in spark.streams.active:

        if query.isActive:
            query.stop()

    spark.stop()

    print(
        "Spark stopped cleanly."
    )