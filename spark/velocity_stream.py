import os
import signal

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    count,
    sum as spark_sum,
    avg,
    max as spark_max,
    approx_count_distinct,
    when,
    lit,
    current_timestamp,
    concat_ws,
    date_format,
    to_json,
    struct,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType,
    BooleanType,
)


# ================================================================
# Configuration
# ================================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

INPUT_TOPIC = os.getenv("KAFKA_TOPIC_ENRICHED", "transactions.enriched")

CUSTOMER_5M_TOPIC = os.getenv("KAFKA_TOPIC_CUSTOMER_5M", "customer.metrics.5m")
CUSTOMER_1H_TOPIC = os.getenv("KAFKA_TOPIC_CUSTOMER_1H", "customer.metrics.1h")
CUSTOMER_24H_TOPIC = os.getenv("KAFKA_TOPIC_CUSTOMER_24H", "customer.metrics.24h")
MERCHANT_5M_TOPIC = os.getenv("KAFKA_TOPIC_MERCHANT_5M", "merchant.metrics.5m")

WATERMARK_DELAY = os.getenv("SPARK_WATERMARK_DELAY", "15 minutes")

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_ROOT", "checkpoints")

CUSTOMER_5M_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/velocity/customer_5m"
)

CUSTOMER_1H_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/velocity/customer_1h"
)

CUSTOMER_24H_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/velocity/customer_24h"
)

MERCHANT_5M_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/velocity/merchant_5m"
)


# ================================================================
# transactions.enriched schema
# ================================================================

enriched_schema = StructType([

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

    # Customer enrichment
    StructField("customer_segment", StringType(), True),
    StructField("customer_risk_level", StringType(), True),
    StructField("customer_home_city", StringType(), True),
    StructField("customer_home_state", StringType(), True),
    StructField("customer_home_latitude", DoubleType(), True),
    StructField("customer_home_longitude", DoubleType(), True),
    StructField("customer_account_age_days", IntegerType(), True),

    # Merchant enrichment
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("merchant_city", StringType(), True),
    StructField("merchant_state", StringType(), True),
    StructField("merchant_latitude", DoubleType(), True),
    StructField("merchant_longitude", DoubleType(), True),
    StructField("merchant_risk_level", StringType(), True),

    # Derived enrichment fields
    StructField(
        "distance_from_customer_home_km",
        DoubleType(),
        True
    ),

    StructField(
        "distance_from_merchant_km",
        DoubleType(),
        True
    ),

    StructField(
        "customer_merchant_same_state",
        BooleanType(),
        True
    ),

    StructField(
        "arrival_lag_seconds",
        LongType(),
        True
    ),

    StructField("enriched_at", StringType(), True),

    # Lineage
    StructField("source_topic", StringType(), True),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),

    StructField("validation_topic", StringType(), True),
    StructField("validation_partition", IntegerType(), True),
    StructField("validation_offset", LongType(), True),

    StructField("dedup_topic", StringType(), True),
    StructField("dedup_partition", IntegerType(), True),
    StructField("dedup_offset", LongType(), True),

    StructField("pipeline_stage", StringType(), True),
])


# ================================================================
# Spark Session
# ================================================================

spark = (
    SparkSession.builder

    .appName(
        "PaymentTransactionVelocity"
    )

    # This job runs four streaming queries.
    .master(
        "local[4]"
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
print("PAYMENT TRANSACTION INTELLIGENCE PIPELINE")
print("=" * 80)
print(f"Input topic     : {INPUT_TOPIC}")
print(f"Watermark       : {WATERMARK_DELAY}")
print()
print(f"Customer 5 min  : {CUSTOMER_5M_TOPIC}")
print(f"Customer 1 hour : {CUSTOMER_1H_TOPIC}")
print(f"Customer 24 hr  : {CUSTOMER_24H_TOPIC}")
print(f"Merchant 5 min  : {MERCHANT_5M_TOPIC}")
print("=" * 80)


# ================================================================
# Read enriched transactions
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
# Parse Kafka JSON
# ================================================================

transactions_df = (
    kafka_df

    .select(
        col("key")
        .cast("string")
        .alias("kafka_key"),

        col("value")
        .cast("string")
        .alias("raw_payload")
    )

    .withColumn(
        "transaction",

        from_json(
            col("raw_payload"),
            enriched_schema
        )
    )

    .select(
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
# CUSTOMER — 5 MINUTE ROLLING METRICS
#
# Window: 5 minutes
# Slide:  1 minute
# ================================================================

customer_5m_df = (

    transactions_df

    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )

    .groupBy(

        col("customer_id"),

        window(
            col("event_timestamp"),
            "5 minutes",
            "1 minute"
        )
    )

    .agg(

        count("*")
        .alias(
            "transactions_last_5_min"
        ),

        spark_sum("amount")
        .alias(
            "amount_last_5_min"
        ),

        avg("amount")
        .alias(
            "average_transaction_amount_5_min"
        ),

        spark_max("amount")
        .alias(
            "max_transaction_amount_5_min"
        ),

        approx_count_distinct(
            "merchant_id"
        )
        .alias(
            "approx_unique_merchants_last_5_min"
        )
    )
)


customer_5m_output = (

    customer_5m_df

    .withColumn(
        "window_start",
        col("window.start")
    )

    .withColumn(
        "window_end",
        col("window.end")
    )

    .withColumn(
        "metric_updated_at",
        current_timestamp()
    )
)


customer_5m_kafka = customer_5m_output.select(

    concat_ws(
        "|",
        col("customer_id"),
        lit("5m"),
        date_format(
            col("window_start"),
            "yyyy-MM-dd'T'HH:mm:ss"
        )
    )
    .alias("key"),

    to_json(
        struct(

            col("customer_id"),

            lit("5m")
            .alias("metric_window"),

            col("window_start"),
            col("window_end"),

            col("transactions_last_5_min"),
            col("amount_last_5_min"),

            col(
                "average_transaction_amount_5_min"
            ),

            col(
                "max_transaction_amount_5_min"
            ),

            col(
                "approx_unique_merchants_last_5_min"
            ),

            col("metric_updated_at"),

            lit(
                "CUSTOMER_VELOCITY"
            )
            .alias("metric_type")
        )
    ).alias("value")
)


# ================================================================
# CUSTOMER — 1 HOUR ROLLING METRICS
#
# Window: 1 hour
# Slide:  5 minutes
# ================================================================

customer_1h_df = (

    transactions_df

    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )

    .groupBy(

        col("customer_id"),

        window(
            col("event_timestamp"),
            "1 hour",
            "5 minutes"
        )
    )

    .agg(

        count("*")
        .alias(
            "transactions_last_1_hour"
        ),

        spark_sum("amount")
        .alias(
            "amount_last_1_hour"
        ),

        avg("amount")
        .alias(
            "average_transaction_amount_1_hour"
        ),

        spark_max("amount")
        .alias(
            "max_transaction_amount_1_hour"
        ),

        approx_count_distinct(
            "merchant_id"
        )
        .alias(
            "approx_unique_merchants_last_1_hour"
        ),

        spark_sum(

            when(
                col(
                    "customer_merchant_same_state"
                ) == False,
                1
            ).otherwise(0)

        ).alias(
            "out_of_state_transactions_last_1_hour"
        )
    )
)


customer_1h_output = (

    customer_1h_df

    .withColumn(
        "window_start",
        col("window.start")
    )

    .withColumn(
        "window_end",
        col("window.end")
    )

    .withColumn(
        "metric_updated_at",
        current_timestamp()
    )
)


customer_1h_kafka = customer_1h_output.select(

    concat_ws(
        "|",
        col("customer_id"),
        lit("1h"),
        date_format(
            col("window_start"),
            "yyyy-MM-dd'T'HH:mm:ss"
        )
    )
    .alias("key"),

    to_json(
        struct(

            col("customer_id"),

            lit("1h")
            .alias("metric_window"),

            col("window_start"),
            col("window_end"),

            col("transactions_last_1_hour"),
            col("amount_last_1_hour"),

            col(
                "average_transaction_amount_1_hour"
            ),

            col(
                "max_transaction_amount_1_hour"
            ),

            col(
                "approx_unique_merchants_last_1_hour"
            ),

            col(
                "out_of_state_transactions_last_1_hour"
            ),

            col("metric_updated_at"),

            lit(
                "CUSTOMER_VELOCITY"
            )
            .alias("metric_type")
        )
    ).alias("value")
)


# ================================================================
# CUSTOMER — 24 HOUR ROLLING METRICS
#
# Window: 24 hours
# Slide:  1 hour
#
# An event can therefore contribute to up to 24 windows.
# ================================================================

customer_24h_df = (

    transactions_df

    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )

    .groupBy(

        col("customer_id"),

        window(
            col("event_timestamp"),
            "24 hours",
            "1 hour"
        )
    )

    .agg(

        count("*")
        .alias(
            "transactions_last_24_hours"
        ),

        spark_sum("amount")
        .alias(
            "amount_last_24_hours"
        ),

        avg("amount")
        .alias(
            "average_transaction_amount_24_hours"
        ),

        spark_max("amount")
        .alias(
            "max_transaction_amount_24_hours"
        )
    )
)


customer_24h_output = (

    customer_24h_df

    .withColumn(
        "window_start",
        col("window.start")
    )

    .withColumn(
        "window_end",
        col("window.end")
    )

    .withColumn(
        "metric_updated_at",
        current_timestamp()
    )
)


customer_24h_kafka = customer_24h_output.select(

    concat_ws(
        "|",
        col("customer_id"),
        lit("24h"),
        date_format(
            col("window_start"),
            "yyyy-MM-dd'T'HH:mm:ss"
        )
    )
    .alias("key"),

    to_json(
        struct(

            col("customer_id"),

            lit("24h")
            .alias("metric_window"),

            col("window_start"),
            col("window_end"),

            col(
                "transactions_last_24_hours"
            ),

            col(
                "amount_last_24_hours"
            ),

            col(
                "average_transaction_amount_24_hours"
            ),

            col(
                "max_transaction_amount_24_hours"
            ),

            col("metric_updated_at"),

            lit(
                "CUSTOMER_VELOCITY"
            )
            .alias("metric_type")
        )
    ).alias("value")
)


# ================================================================
# MERCHANT — 5 MINUTE VELOCITY
# ================================================================

merchant_5m_df = (

    transactions_df

    .withWatermark(
        "event_timestamp",
        WATERMARK_DELAY
    )

    .groupBy(

        col("merchant_id"),

        window(
            col("event_timestamp"),
            "5 minutes",
            "1 minute"
        )
    )

    .agg(

        count("*")
        .alias(
            "merchant_transaction_velocity_5_min"
        ),

        spark_sum("amount")
        .alias(
            "merchant_amount_velocity_5_min"
        ),

        avg("amount")
        .alias(
            "merchant_average_amount_5_min"
        ),

        spark_max("amount")
        .alias(
            "merchant_max_amount_5_min"
        ),

        approx_count_distinct(
            "customer_id"
        )
        .alias(
            "approx_unique_customers_5_min"
        ),

        spark_sum(

            when(
                col("customer_risk_level")
                == "HIGH",
                1
            ).otherwise(0)

        ).alias(
            "high_risk_customer_transactions_5_min"
        )
    )
)


merchant_5m_output = (

    merchant_5m_df

    .withColumn(
        "window_start",
        col("window.start")
    )

    .withColumn(
        "window_end",
        col("window.end")
    )

    .withColumn(
        "metric_updated_at",
        current_timestamp()
    )
)


merchant_5m_kafka = merchant_5m_output.select(

    concat_ws(
        "|",
        col("merchant_id"),
        lit("5m"),
        date_format(
            col("window_start"),
            "yyyy-MM-dd'T'HH:mm:ss"
        )
    )
    .alias("key"),

    to_json(
        struct(

            col("merchant_id"),

            lit("5m")
            .alias("metric_window"),

            col("window_start"),
            col("window_end"),

            col(
                "merchant_transaction_velocity_5_min"
            ),

            col(
                "merchant_amount_velocity_5_min"
            ),

            col(
                "merchant_average_amount_5_min"
            ),

            col(
                "merchant_max_amount_5_min"
            ),

            col(
                "approx_unique_customers_5_min"
            ),

            col(
                "high_risk_customer_transactions_5_min"
            ),

            col("metric_updated_at"),

            lit(
                "MERCHANT_VELOCITY"
            )
            .alias("metric_type")
        )
    ).alias("value")
)


# ================================================================
# Helper function for Kafka writers
# ================================================================

def start_kafka_query(
    dataframe,
    query_name,
    topic,
    checkpoint
):

    return (
        dataframe

        .writeStream

        .queryName(
            query_name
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
            topic
        )

        .option(
            "kafka.acks",
            "all"
        )

        .option(
            "checkpointLocation",
            checkpoint
        )

        # IMPORTANT:
        # Aggregates keep changing while the window remains open.
        .outputMode(
            "update"
        )

        .trigger(
            processingTime="10 seconds"
        )

        .start()
    )


# ================================================================
# Start metric queries
# ================================================================

customer_5m_query = start_kafka_query(
    customer_5m_kafka,
    "customer-5m-velocity",
    CUSTOMER_5M_TOPIC,
    CUSTOMER_5M_CHECKPOINT
)


customer_1h_query = start_kafka_query(
    customer_1h_kafka,
    "customer-1h-velocity",
    CUSTOMER_1H_TOPIC,
    CUSTOMER_1H_CHECKPOINT
)


customer_24h_query = start_kafka_query(
    customer_24h_kafka,
    "customer-24h-velocity",
    CUSTOMER_24H_TOPIC,
    CUSTOMER_24H_CHECKPOINT
)


merchant_5m_query = start_kafka_query(
    merchant_5m_kafka,
    "merchant-5m-velocity",
    MERCHANT_5M_TOPIC,
    MERCHANT_5M_CHECKPOINT
)


print()
print("Velocity pipeline started.")
print()
print(
    f"Customer 5m  -> {CUSTOMER_5M_TOPIC}"
)
print(
    f"Customer 1h  -> {CUSTOMER_1H_TOPIC}"
)
print(
    f"Customer 24h -> {CUSTOMER_24H_TOPIC}"
)
print(
    f"Merchant 5m  -> {MERCHANT_5M_TOPIC}"
)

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
        "Stopping metric queries..."
    )

    for query in spark.streams.active:

        if query.isActive:
            query.stop()

    spark.stop()

    print(
        "Spark stopped cleanly."
    )