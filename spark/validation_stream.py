import os
import signal

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    when,
    lit,
    concat_ws,
    length,
    trim,
    to_json,
    struct,
    coalesce,
    concat,
    current_timestamp,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)


# ================================================================
# Configuration
# ================================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

RAW_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "transactions.raw")
VALID_TOPIC = os.getenv("KAFKA_TOPIC_VALID", "transactions.valid")
DLQ_TOPIC = os.getenv("KAFKA_TOPIC_DLQ", "transactions.dlq")

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_ROOT", "checkpoints")
VALID_CHECKPOINT = f"{CHECKPOINT_ROOT}/validation/valid"
DLQ_CHECKPOINT = f"{CHECKPOINT_ROOT}/validation/dlq"

SUPPORTED_CURRENCIES = [
    "USD",
    "EUR",
    "GBP",
    "CAD",
]

SUPPORTED_EVENT_VERSION = 1


# ================================================================
# Transaction schema
# ================================================================
#
# _corrupt_record is deliberately included.
#
# If JSON cannot be parsed correctly, Spark's PERMISSIVE JSON
# parser can place the bad payload here instead of crashing
# the streaming query.
# ================================================================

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

    # Used by Spark to capture malformed JSON.
    StructField("_corrupt_record", StringType(), True),
])


# ================================================================
# Spark session
# ================================================================

spark = (
    SparkSession.builder
    .appName("PaymentTransactionValidation")
    .master("local[2]")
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


spark.sparkContext.setLogLevel("WARN")


print("=" * 80)
print("PAYMENT TRANSACTION VALIDATION PIPELINE")
print("=" * 80)
print(f"Source topic       : {RAW_TOPIC}")
print(f"Valid topic        : {VALID_TOPIC}")
print(f"DLQ topic          : {DLQ_TOPIC}")
print(f"Kafka              : {KAFKA_BOOTSTRAP_SERVERS}")
print("=" * 80)


# ================================================================
# Read raw Kafka stream
# ================================================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option(
        "subscribe",
        RAW_TOPIC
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
# Preserve Kafka metadata
# ================================================================

raw_df = kafka_df.select(

    col("key")
    .cast("string")
    .alias("kafka_key"),

    col("value")
    .cast("string")
    .alias("raw_payload"),

    col("topic"),

    col("partition"),

    col("offset"),

    col("timestamp")
    .alias("kafka_timestamp")
)


# ================================================================
# Parse JSON
# ================================================================
#
# PERMISSIVE:
#
# Instead of killing the stream when malformed JSON arrives,
# Spark captures the problematic input in _corrupt_record.
#
# ================================================================

parsed_df = (
    raw_df
    .withColumn(
        "parsed",

        from_json(
            col("raw_payload"),

            transaction_schema,

            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            }
        )
    )
    .select(
        "kafka_key",
        "raw_payload",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "parsed.*",
    )
)


# ================================================================
# Event-time conversion
# ================================================================
#
# Original:
#
# "2026-09-19T23:30:21.123456Z"
#
#             ↓
#
# Spark TimestampType
#
# ================================================================

parsed_df = (
    parsed_df
    .withColumn(
        "event_timestamp",
        to_timestamp(
            col("event_time")
        )
    )
)


# ================================================================
# Business-rule validation
# ================================================================
#
# concat_ws ignores NULL entries.
#
# This lets us collect MULTIPLE reasons for one bad transaction.
#
# Example:
#
# MISSING_CUSTOMER_ID|NON_POSITIVE_AMOUNT
#
# ================================================================

business_reasons = concat_ws(

    "|",

    # ------------------------------------------------------------
    # Transaction ID
    # ------------------------------------------------------------

    when(
        col("transaction_id").isNull()
        |
        (length(trim(col("transaction_id"))) == 0),

        lit("MISSING_TRANSACTION_ID")
    ),

    # ------------------------------------------------------------
    # Run ID
    # ------------------------------------------------------------

    when(
        col("run_id").isNull()
        |
        (length(trim(col("run_id"))) == 0),

        lit("MISSING_RUN_ID")
    ),

    # ------------------------------------------------------------
    # Customer
    # ------------------------------------------------------------

    when(
        col("customer_id").isNull()
        |
        (length(trim(col("customer_id"))) == 0),

        lit("MISSING_CUSTOMER_ID")
    ),

    # ------------------------------------------------------------
    # Merchant
    # ------------------------------------------------------------

    when(
        col("merchant_id").isNull()
        |
        (length(trim(col("merchant_id"))) == 0),

        lit("MISSING_MERCHANT_ID")
    ),

    # ------------------------------------------------------------
    # Amount
    # ------------------------------------------------------------

    when(
        col("amount").isNull(),

        lit("MISSING_OR_INVALID_AMOUNT")
    ),

    when(
        col("amount").isNotNull()
        &
        (col("amount") <= 0),

        lit("NON_POSITIVE_AMOUNT")
    ),

    # ------------------------------------------------------------
    # Currency
    # ------------------------------------------------------------

    when(
        col("currency").isNull()
        |
        (length(trim(col("currency"))) == 0),

        lit("MISSING_CURRENCY")
    ),

    when(
        col("currency").isNotNull()
        &
        (~col("currency").isin(*SUPPORTED_CURRENCIES)),

        lit("UNSUPPORTED_CURRENCY")
    ),

    # ------------------------------------------------------------
    # Latitude
    # ------------------------------------------------------------

    when(
        col("latitude").isNull(),

        lit("MISSING_LATITUDE")
    ),

    when(
        col("latitude").isNotNull()
        &
        (
            (col("latitude") < -90)
            |
            (col("latitude") > 90)
        ),

        lit("INVALID_LATITUDE")
    ),

    # ------------------------------------------------------------
    # Longitude
    # ------------------------------------------------------------

    when(
        col("longitude").isNull(),

        lit("MISSING_LONGITUDE")
    ),

    when(
        col("longitude").isNotNull()
        &
        (
            (col("longitude") < -180)
            |
            (col("longitude") > 180)
        ),

        lit("INVALID_LONGITUDE")
    ),

    # ------------------------------------------------------------
    # Device
    # ------------------------------------------------------------

    when(
        col("device_id").isNull()
        |
        (length(trim(col("device_id"))) == 0),

        lit("MISSING_DEVICE_ID")
    ),

    # ------------------------------------------------------------
    # Event time
    # ------------------------------------------------------------

    when(
        col("event_time").isNull()
        |
        (length(trim(col("event_time"))) == 0),

        lit("MISSING_EVENT_TIME")
    ),

    when(
        col("event_time").isNotNull()
        &
        col("event_timestamp").isNull(),

        lit("INVALID_EVENT_TIME")
    ),

    # ------------------------------------------------------------
    # Event version
    # ------------------------------------------------------------

    when(
        col("event_version").isNull(),

        lit("MISSING_EVENT_VERSION")
    ),

    when(
        col("event_version").isNotNull()
        &
        (
            col("event_version")
            != SUPPORTED_EVENT_VERSION
        ),

        lit("UNSUPPORTED_EVENT_VERSION")
    )
)


# ================================================================
# Add validation metadata
# ================================================================

validated_df = (
    parsed_df

    .withColumn(
        "_business_reasons",
        business_reasons
    )

    .withColumn(
        "rejection_type",

        when(
            col("_corrupt_record").isNotNull(),
            lit("SYNTAX")
        )

        .when(
            length(col("_business_reasons")) > 0,
            lit("BUSINESS_RULE")
        )

        .otherwise(
            lit(None).cast("string")
        )
    )

    .withColumn(
        "rejection_reason",

        when(
            col("_corrupt_record").isNotNull(),
            lit("MALFORMED_JSON")
        )

        .otherwise(
            col("_business_reasons")
        )
    )

    .withColumn(
        "is_valid",

        col("_corrupt_record").isNull()
        &
        (
            length(col("_business_reasons")) == 0
        )
    )

    .withColumn(
        "validated_at",
        current_timestamp()
    )
)


# ================================================================
# Branch the stream
# ================================================================

valid_df = (
    validated_df
    .filter(
        col("is_valid")
    )
)


invalid_df = (
    validated_df
    .filter(
        ~col("is_valid")
    )
)


# ================================================================
# VALID Kafka payload
# ================================================================
#
# Kafka sink requires:
#
# key
# value
#
# Both can be strings.
#
# Customer ID remains our Kafka key.
# ================================================================

valid_kafka_df = valid_df.select(

    col("customer_id")
    .cast("string")
    .alias("key"),

    to_json(

        struct(

            col("transaction_id"),
            col("run_id"),
            col("customer_id"),
            col("merchant_id"),
            col("amount"),
            col("currency"),
            col("latitude"),
            col("longitude"),
            col("device_id"),

            # Converted TimestampType
            col("event_timestamp")
            .alias("event_time"),

            col("event_version"),

            # Lineage
            col("topic")
            .alias("source_topic"),

            col("partition")
            .alias("source_partition"),

            col("offset")
            .alias("source_offset"),

            col("kafka_timestamp")
            .alias("source_kafka_timestamp"),

            col("validated_at")
        ),

        {
            "timestampFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
        }

    ).alias("value")
)


# ================================================================
# DLQ payload
# ================================================================

dlq_event_id = concat(

    col("topic"),

    lit(":"),

    col("partition").cast("string"),

    lit(":"),

    col("offset").cast("string")
)


dlq_kafka_df = invalid_df.select(

    coalesce(

        col("transaction_id"),

        col("kafka_key"),

        dlq_event_id

    )
    .cast("string")
    .alias("key"),


    to_json(

        struct(

            dlq_event_id
            .alias("dlq_event_id"),

            lit("VALIDATION")
            .alias("pipeline_stage"),

            col("rejection_type"),

            col("rejection_reason"),

            col("validated_at")
            .alias("rejected_at"),

            # Original Kafka location
            col("topic")
            .alias("source_topic"),

            col("partition")
            .alias("source_partition"),

            col("offset")
            .alias("source_offset"),

            col("kafka_timestamp")
            .alias("source_kafka_timestamp"),

            col("kafka_key")
            .alias("original_kafka_key"),

            # Preserve original message
            col("raw_payload"),

            col("_corrupt_record")
            .alias("parser_corrupt_record"),

            # Whatever fields were successfully parsed
            col("transaction_id"),
            col("run_id"),
            col("customer_id"),
            col("merchant_id"),
            col("amount"),
            col("currency"),
            col("event_time")
            .alias("original_event_time"),

            col("event_timestamp")

        ),

        {
            "timestampFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
        }

    ).alias("value")
)


# ================================================================
# Write VALID records to Kafka
# ================================================================

valid_query = (

    valid_kafka_df
    .writeStream

    .queryName(
        "valid-transaction-writer"
    )

    .format("kafka")

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "topic",
        VALID_TOPIC
    )

    .option(
        "kafka.acks",
        "all"
    )

    .option(
        "checkpointLocation",
        VALID_CHECKPOINT
    )

    .outputMode("append")

    .trigger(
        processingTime="5 seconds"
    )

    .start()
)


# ================================================================
# Write INVALID records to Kafka DLQ
# ================================================================

dlq_query = (

    dlq_kafka_df
    .writeStream

    .queryName(
        "transaction-dlq-writer"
    )

    .format("kafka")

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "topic",
        DLQ_TOPIC
    )

    .option(
        "kafka.acks",
        "all"
    )

    .option(
        "checkpointLocation",
        DLQ_CHECKPOINT
    )

    .outputMode("append")

    .trigger(
        processingTime="5 seconds"
    )

    .start()
)


print()
print("Validation pipeline started.")
print()
print(f"VALID records  -> {VALID_TOPIC}")
print(f"INVALID records -> {DLQ_TOPIC}")
print()
print("Press CTRL+C to stop.")


# ================================================================
# Graceful shutdown
# ================================================================

def handle_interrupt(signum, frame):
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
        "Stopping streaming queries..."
    )

    for query in spark.streams.active:

        if query.isActive:
            query.stop()

    spark.stop()

    print(
        "Spark stopped cleanly."
    )