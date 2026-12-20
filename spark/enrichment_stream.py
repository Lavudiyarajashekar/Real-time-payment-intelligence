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
    concat_ws,
    when,
    length,
    broadcast,
    radians,
    sin,
    cos,
    asin,
    sqrt,
    pow,
    greatest,
    least,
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

INPUT_TOPIC = os.getenv("KAFKA_TOPIC_DEDUPED", "transactions.deduped")
OUTPUT_TOPIC = os.getenv("KAFKA_TOPIC_ENRICHED", "transactions.enriched")
DLQ_TOPIC = os.getenv("KAFKA_TOPIC_DLQ", "transactions.dlq")

CUSTOMER_FILE = os.getenv("CUSTOMER_REFERENCE_FILE", "data/customers/customers.json")
MERCHANT_FILE = os.getenv("MERCHANT_REFERENCE_FILE", "data/merchants/merchants.json")

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_ROOT", "checkpoints")
ENRICHED_CHECKPOINT = f"{CHECKPOINT_ROOT}/enrichment/enriched"
DLQ_CHECKPOINT = f"{CHECKPOINT_ROOT}/enrichment/dlq"

EARTH_RADIUS_KM = 6371.0088


# ================================================================
# Input transaction schema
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

    StructField("processing_timestamp", StringType(), True),
    StructField("arrival_lag_seconds", LongType(), True),

    StructField("source_topic", StringType(), True),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("source_kafka_timestamp", StringType(), True),

    StructField("validation_topic", StringType(), True),
    StructField("validation_partition", IntegerType(), True),
    StructField("validation_offset", LongType(), True),
    StructField(
        "validation_kafka_timestamp",
        StringType(),
        True
    ),

    StructField("pipeline_stage", StringType(), True),
    StructField("watermark_policy", StringType(), True),
])


# ================================================================
# Customer dimension schema
# ================================================================

customer_schema = StructType([

    StructField(
        "customer_id",
        StringType(),
        False
    ),

    StructField(
        "home_city",
        StringType(),
        True
    ),

    StructField(
        "home_state",
        StringType(),
        True
    ),

    StructField(
        "home_latitude",
        DoubleType(),
        True
    ),

    StructField(
        "home_longitude",
        DoubleType(),
        True
    ),

    StructField(
        "segment",
        StringType(),
        True
    ),

    StructField(
        "risk_level",
        StringType(),
        True
    ),

    StructField(
        "account_age_days",
        IntegerType(),
        True
    ),
])


# ================================================================
# Merchant dimension schema
# ================================================================

merchant_schema = StructType([

    StructField(
        "merchant_id",
        StringType(),
        False
    ),

    StructField(
        "merchant_name",
        StringType(),
        True
    ),

    StructField(
        "merchant_category",
        StringType(),
        True
    ),

    StructField(
        "city",
        StringType(),
        True
    ),

    StructField(
        "state",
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
        "merchant_risk_level",
        StringType(),
        True
    ),
])


# ================================================================
# Spark session
# ================================================================

spark = (
    SparkSession.builder

    .appName(
        "PaymentTransactionEnrichment"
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


# ================================================================
# Load static customer dimension
# ================================================================

customers_df = (
    spark.read

    .schema(
        customer_schema
    )

    .option(
        "multiline",
        "true"
    )

    .json(
        CUSTOMER_FILE
    )

    .select(

        col("customer_id")
        .alias("customer_dim_id"),

        col("home_city")
        .alias("customer_home_city"),

        col("home_state")
        .alias("customer_home_state"),

        col("home_latitude")
        .alias("customer_home_latitude"),

        col("home_longitude")
        .alias("customer_home_longitude"),

        col("segment")
        .alias("customer_segment"),

        col("risk_level")
        .alias("customer_risk_level"),

        col("account_age_days")
        .alias("customer_account_age_days")
    )
)


# ================================================================
# Load static merchant dimension
# ================================================================

merchants_df = (
    spark.read

    .schema(
        merchant_schema
    )

    .option(
        "multiline",
        "true"
    )

    .json(
        MERCHANT_FILE
    )

    .select(

        col("merchant_id")
        .alias("merchant_dim_id"),

        col("merchant_name"),

        col("merchant_category"),

        col("city")
        .alias("merchant_city"),

        col("state")
        .alias("merchant_state"),

        col("latitude")
        .alias("merchant_latitude"),

        col("longitude")
        .alias("merchant_longitude"),

        col("merchant_risk_level")
    )
)


# ================================================================
# Validate reference datasets before starting stream
# ================================================================

customer_count = customers_df.count()
merchant_count = merchants_df.count()


print("=" * 80)
print("PAYMENT TRANSACTION ENRICHMENT PIPELINE")
print("=" * 80)

print(
    f"Input topic        : {INPUT_TOPIC}"
)

print(
    f"Output topic       : {OUTPUT_TOPIC}"
)

print(
    f"DLQ topic          : {DLQ_TOPIC}"
)

print(
    f"Customer records   : {customer_count}"
)

print(
    f"Merchant records   : {merchant_count}"
)

print("=" * 80)


if customer_count == 0:

    raise RuntimeError(
        "Customer reference dataset is empty."
    )


if merchant_count == 0:

    raise RuntimeError(
        "Merchant reference dataset is empty."
    )


# ================================================================
# Read transaction stream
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
# Preserve Stage-5 Kafka lineage
# ================================================================

raw_df = kafka_df.select(

    col("key")
    .cast("string")
    .alias("kafka_key"),

    col("value")
    .cast("string")
    .alias("raw_payload"),

    col("topic")
    .alias("dedup_topic"),

    col("partition")
    .alias("dedup_partition"),

    col("offset")
    .alias("dedup_offset"),

    col("timestamp")
    .alias("dedup_kafka_timestamp")
)


# ================================================================
# Parse JSON
# ================================================================

transactions_df = (

    raw_df

    .withColumn(

        "transaction",

        from_json(
            col("raw_payload"),
            transaction_schema
        )
    )

    .select(

        "kafka_key",
        "raw_payload",

        "dedup_topic",
        "dedup_partition",
        "dedup_offset",
        "dedup_kafka_timestamp",

        "transaction.*"
    )

    .withColumn(

        "event_timestamp",

        to_timestamp(
            col("event_time")
        )
    )
)


# ================================================================
# STREAM → STATIC customer join
# ================================================================

customer_enriched_df = (

    transactions_df

    .join(

        broadcast(
            customers_df
        ),

        transactions_df["customer_id"]
        ==
        customers_df["customer_dim_id"],

        "left_outer"
    )
)


# ================================================================
# STREAM → STATIC merchant join
# ================================================================

fully_joined_df = (

    customer_enriched_df

    .join(

        broadcast(
            merchants_df
        ),

        customer_enriched_df["merchant_id"]
        ==
        merchants_df["merchant_dim_id"],

        "left_outer"
    )
)


# ================================================================
# Reference-data validation
# ================================================================

reference_rejection_reason = concat_ws(

    "|",

    when(

        col("customer_dim_id").isNull(),

        lit(
            "MISSING_CUSTOMER_REFERENCE"
        )
    ),

    when(

        col("merchant_dim_id").isNull(),

        lit(
            "MISSING_MERCHANT_REFERENCE"
        )
    )
)


enrichment_validated_df = (

    fully_joined_df

    .withColumn(

        "enrichment_rejection_reason",

        reference_rejection_reason
    )

    .withColumn(

        "enrichment_valid",

        length(
            col(
                "enrichment_rejection_reason"
            )
        ) == 0
    )
)


# ================================================================
# Split matched and unmatched transactions
# ================================================================

matched_df = (

    enrichment_validated_df

    .filter(
        col("enrichment_valid")
    )
)


unmatched_df = (

    enrichment_validated_df

    .filter(
        ~col("enrichment_valid")
    )
)


# ================================================================
# Derived geographical features
# ================================================================
#
# Haversine distance:
#
# customer home coordinates
#            ↓
# transaction coordinates
#
# This is NOT distance from previous transaction.
#
# That will require customer-level state later.
#
# ================================================================

customer_lat = radians(
    col("customer_home_latitude")
)

customer_lon = radians(
    col("customer_home_longitude")
)

transaction_lat = radians(
    col("latitude")
)

transaction_lon = radians(
    col("longitude")
)


latitude_delta = (
    transaction_lat
    -
    customer_lat
)


longitude_delta = (
    transaction_lon
    -
    customer_lon
)


customer_distance_a = (

    pow(
        sin(
            latitude_delta / 2
        ),
        2
    )

    +

    cos(
        customer_lat
    )

    *

    cos(
        transaction_lat
    )

    *

    pow(
        sin(
            longitude_delta / 2
        ),
        2
    )
)


customer_home_distance = (

    2

    *

    EARTH_RADIUS_KM

    *

    asin(
        sqrt(
            least(
                lit(1.0),
                greatest(lit(0.0), customer_distance_a)
            )
        )
    )
)


# ================================================================
# Transaction-location → merchant-location distance
# ================================================================

merchant_lat = radians(
    col("merchant_latitude")
)

merchant_lon = radians(
    col("merchant_longitude")
)


merchant_lat_delta = (

    transaction_lat
    -
    merchant_lat
)


merchant_lon_delta = (

    transaction_lon
    -
    merchant_lon
)


merchant_distance_a = (

    pow(
        sin(
            merchant_lat_delta / 2
        ),
        2
    )

    +

    cos(
        merchant_lat
    )

    *

    cos(
        transaction_lat
    )

    *

    pow(
        sin(
            merchant_lon_delta / 2
        ),
        2
    )
)


transaction_merchant_distance = (

    2

    *

    EARTH_RADIUS_KM

    *

    asin(
        sqrt(
            least(
                lit(1.0),
                greatest(lit(0.0), merchant_distance_a)
            )
        )
    )
)


# ================================================================
# Add enrichment-derived features
# ================================================================

enriched_df = (

    matched_df

    .withColumn(

        "distance_from_customer_home_km",

        customer_home_distance
    )

    .withColumn(

        "distance_from_merchant_km",

        transaction_merchant_distance
    )

    .withColumn(

        "customer_merchant_same_state",

        col("customer_home_state")
        ==
        col("merchant_state")
    )

    .withColumn(

        "enriched_at",

        current_timestamp()
    )
)


# ================================================================
# Serialize enriched event for Kafka
# ================================================================

enriched_kafka_df = enriched_df.select(

    col("customer_id")
    .cast("string")
    .alias("key"),


    to_json(

        struct(

            # ----------------------------------------------------
            # Transaction
            # ----------------------------------------------------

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


            # ----------------------------------------------------
            # Customer enrichment
            # ----------------------------------------------------

            col("customer_segment"),

            col("customer_risk_level"),

            col("customer_home_city"),

            col("customer_home_state"),

            col("customer_home_latitude"),

            col("customer_home_longitude"),

            col("customer_account_age_days"),


            # ----------------------------------------------------
            # Merchant enrichment
            # ----------------------------------------------------

            col("merchant_name"),

            col("merchant_category"),

            col("merchant_city"),

            col("merchant_state"),

            col("merchant_latitude"),

            col("merchant_longitude"),

            col("merchant_risk_level"),


            # ----------------------------------------------------
            # Derived geographical attributes
            # ----------------------------------------------------

            col(
                "distance_from_customer_home_km"
            ),

            col(
                "distance_from_merchant_km"
            ),

            col(
                "customer_merchant_same_state"
            ),


            # ----------------------------------------------------
            # Timing
            # ----------------------------------------------------

            col("arrival_lag_seconds"),

            col("enriched_at"),


            # ----------------------------------------------------
            # Original RAW lineage
            # ----------------------------------------------------

            col("source_topic"),
            col("source_partition"),
            col("source_offset"),


            # ----------------------------------------------------
            # Stage-4 lineage
            # ----------------------------------------------------

            col("validation_topic"),
            col("validation_partition"),
            col("validation_offset"),


            # ----------------------------------------------------
            # Stage-5 lineage
            # ----------------------------------------------------

            col("dedup_topic"),
            col("dedup_partition"),
            col("dedup_offset"),

            lit(
                "ENRICHMENT"
            ).alias(
                "pipeline_stage"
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
# Reference-data failures → DLQ
# ================================================================

enrichment_dlq_df = unmatched_df.select(

    col("transaction_id")
    .cast("string")
    .alias("key"),


    to_json(

        struct(

            col("transaction_id"),
            col("run_id"),

            lit(
                "ENRICHMENT"
            ).alias(
                "pipeline_stage"
            ),

            lit(
                "REFERENCE_DATA"
            ).alias(
                "rejection_type"
            ),

            col(
                "enrichment_rejection_reason"
            ).alias(
                "rejection_reason"
            ),

            current_timestamp()
            .alias(
                "rejected_at"
            ),

            col("customer_id"),
            col("merchant_id"),

            col("raw_payload"),

            col("dedup_topic")
            .alias(
                "source_topic"
            ),

            col("dedup_partition")
            .alias(
                "source_partition"
            ),

            col("dedup_offset")
            .alias(
                "source_offset"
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
# Enriched Kafka writer
# ================================================================

enriched_query = (

    enriched_kafka_df

    .writeStream

    .queryName(
        "transaction-enrichment-writer"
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
        OUTPUT_TOPIC
    )

    .option(
        "kafka.acks",
        "all"
    )

    .option(
        "checkpointLocation",
        ENRICHED_CHECKPOINT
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
# Enrichment DLQ writer
# ================================================================

dlq_query = (

    enrichment_dlq_df

    .writeStream

    .queryName(
        "enrichment-dlq-writer"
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

    .outputMode(
        "append"
    )

    .trigger(
        processingTime="5 seconds"
    )

    .start()
)


print()
print("Enrichment pipeline started.")
print()

print(
    f"Enriched transactions -> {OUTPUT_TOPIC}"
)

print(
    f"Reference failures    -> {DLQ_TOPIC}"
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
        "Stopping enrichment queries..."
    )

    for query in spark.streams.active:

        if query.isActive:
            query.stop()

    spark.stop()

    print(
        "Spark stopped cleanly."
    )