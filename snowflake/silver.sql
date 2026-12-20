-- ============================================================
-- PAYMENT INTELLIGENCE PLATFORM
-- RAW -> SILVER
-- ============================================================

USE ROLE PAYMENT_ANALYTICS_ROLE;

USE WAREHOUSE PAYMENT_ANALYTICS_WH;

USE DATABASE PAYMENT_INTELLIGENCE;

USE SCHEMA SILVER;


-- ============================================================
-- SILVER TRANSACTIONS
--
-- Goals:
--   1. Flatten RECORD_CONTENT
--   2. Apply strong types
--   3. Preserve Kafka metadata
--   4. Deduplicate by transaction_id
-- ============================================================

CREATE OR REPLACE TABLE SILVER_TRANSACTIONS AS

WITH TYPED_TRANSACTIONS AS (

    SELECT

        -- ----------------------------------------------------
        -- Transaction identifiers
        -- ----------------------------------------------------

        RECORD_CONTENT:transaction_id::STRING
            AS TRANSACTION_ID,

        RECORD_CONTENT:run_id::STRING
            AS RUN_ID,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:merchant_id::STRING
            AS MERCHANT_ID,


        -- ----------------------------------------------------
        -- Payment
        -- ----------------------------------------------------

        TRY_TO_DECIMAL(
            RECORD_CONTENT:amount::STRING,
            18,
            2
        ) AS AMOUNT,

        RECORD_CONTENT:currency::STRING
            AS CURRENCY,


        -- ----------------------------------------------------
        -- Transaction location
        -- ----------------------------------------------------

        TRY_TO_DOUBLE(
            RECORD_CONTENT:latitude::STRING
        ) AS LATITUDE,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:longitude::STRING
        ) AS LONGITUDE,


        RECORD_CONTENT:device_id::STRING
            AS DEVICE_ID,


        -- ----------------------------------------------------
        -- Event time
        -- ----------------------------------------------------

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:event_time::STRING
        ) AS EVENT_TIME,

        TRY_TO_NUMBER(
            RECORD_CONTENT:event_version::STRING
        )::INTEGER AS EVENT_VERSION,


        -- ----------------------------------------------------
        -- Customer enrichment
        -- ----------------------------------------------------

        RECORD_CONTENT:customer_segment::STRING
            AS CUSTOMER_SEGMENT,

        RECORD_CONTENT:customer_risk_level::STRING
            AS CUSTOMER_RISK_LEVEL,

        RECORD_CONTENT:customer_home_city::STRING
            AS CUSTOMER_HOME_CITY,

        RECORD_CONTENT:customer_home_state::STRING
            AS CUSTOMER_HOME_STATE,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:customer_home_latitude::STRING
        ) AS CUSTOMER_HOME_LATITUDE,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:customer_home_longitude::STRING
        ) AS CUSTOMER_HOME_LONGITUDE,

        TRY_TO_NUMBER(
            RECORD_CONTENT:customer_account_age_days::STRING
        )::INTEGER AS CUSTOMER_ACCOUNT_AGE_DAYS,


        -- ----------------------------------------------------
        -- Merchant enrichment
        -- ----------------------------------------------------

        RECORD_CONTENT:merchant_name::STRING
            AS MERCHANT_NAME,

        RECORD_CONTENT:merchant_category::STRING
            AS MERCHANT_CATEGORY,

        RECORD_CONTENT:merchant_city::STRING
            AS MERCHANT_CITY,

        RECORD_CONTENT:merchant_state::STRING
            AS MERCHANT_STATE,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:merchant_latitude::STRING
        ) AS MERCHANT_LATITUDE,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:merchant_longitude::STRING
        ) AS MERCHANT_LONGITUDE,

        RECORD_CONTENT:merchant_risk_level::STRING
            AS MERCHANT_RISK_LEVEL,


        -- ----------------------------------------------------
        -- Derived Spark features
        -- ----------------------------------------------------

        TRY_TO_DOUBLE(
            RECORD_CONTENT:distance_from_customer_home_km::STRING
        ) AS DISTANCE_FROM_CUSTOMER_HOME_KM,

        TRY_TO_DOUBLE(
            RECORD_CONTENT:distance_from_merchant_km::STRING
        ) AS DISTANCE_FROM_MERCHANT_KM,

        TRY_TO_BOOLEAN(
            RECORD_CONTENT:customer_merchant_same_state::STRING
        ) AS CUSTOMER_MERCHANT_SAME_STATE,

        TRY_TO_NUMBER(
            RECORD_CONTENT:arrival_lag_seconds::STRING
        ) AS ARRIVAL_LAG_SECONDS,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:enriched_at::STRING
        ) AS ENRICHED_AT,


        -- ----------------------------------------------------
        -- Original RAW lineage produced by Spark
        -- ----------------------------------------------------

        RECORD_CONTENT:source_topic::STRING
            AS SOURCE_TOPIC,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_partition::STRING
        )::INTEGER AS SOURCE_PARTITION,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_offset::STRING
        ) AS SOURCE_OFFSET,


        -- ----------------------------------------------------
        -- Validation-stage lineage
        -- ----------------------------------------------------

        RECORD_CONTENT:validation_topic::STRING
            AS VALIDATION_TOPIC,

        TRY_TO_NUMBER(
            RECORD_CONTENT:validation_partition::STRING
        )::INTEGER AS VALIDATION_PARTITION,

        TRY_TO_NUMBER(
            RECORD_CONTENT:validation_offset::STRING
        ) AS VALIDATION_OFFSET,


        -- ----------------------------------------------------
        -- Dedup-stage lineage
        -- ----------------------------------------------------

        RECORD_CONTENT:dedup_topic::STRING
            AS DEDUP_TOPIC,

        TRY_TO_NUMBER(
            RECORD_CONTENT:dedup_partition::STRING
        )::INTEGER AS DEDUP_PARTITION,

        TRY_TO_NUMBER(
            RECORD_CONTENT:dedup_offset::STRING
        ) AS DEDUP_OFFSET,


        -- ----------------------------------------------------
        -- Kafka -> Snowflake lineage
        -- ----------------------------------------------------

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        RECORD_METADATA:key::STRING
            AS KAFKA_KEY,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,


        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_TRANSACTIONS

)

SELECT *

FROM TYPED_TRANSACTIONS

WHERE TRANSACTION_ID IS NOT NULL

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY TRANSACTION_ID

        ORDER BY
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;



   -- ============================================================
-- CUSTOMER 5-MINUTE METRICS
--
-- RAW contains every streaming UPDATE.
--
-- SILVER keeps the latest version of each metric window.
-- ============================================================

CREATE OR REPLACE TABLE SILVER_CUSTOMER_METRICS_5M AS

WITH TYPED AS (

    SELECT

        RECORD_METADATA:key::STRING
            AS METRIC_KEY,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:metric_window::STRING
            AS METRIC_WINDOW,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_start::STRING
        ) AS WINDOW_START,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_end::STRING
        ) AS WINDOW_END,

        TRY_TO_NUMBER(
            RECORD_CONTENT:transactions_last_5_min::STRING
        ) AS TRANSACTIONS_LAST_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:amount_last_5_min::STRING,
            18,
            2
        ) AS AMOUNT_LAST_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:average_transaction_amount_5_min::STRING,
            18,
            2
        ) AS AVERAGE_TRANSACTION_AMOUNT_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:max_transaction_amount_5_min::STRING,
            18,
            2
        ) AS MAX_TRANSACTION_AMOUNT_5_MIN,

        TRY_TO_NUMBER(
            RECORD_CONTENT:approx_unique_merchants_last_5_min::STRING
        ) AS APPROX_UNIQUE_MERCHANTS_LAST_5_MIN,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:metric_updated_at::STRING
        ) AS METRIC_UPDATED_AT,

        RECORD_CONTENT:metric_type::STRING
            AS METRIC_TYPE,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_CUSTOMER_METRICS_5M

)

SELECT *

FROM TYPED

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY COALESCE(
            METRIC_KEY,
            CUSTOMER_ID
                || '|5m|'
                || TO_VARCHAR(WINDOW_START)
        )

        ORDER BY

            METRIC_UPDATED_AT DESC NULLS LAST,

            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,

            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;



  CREATE OR REPLACE TABLE SILVER_CUSTOMER_METRICS_1H AS

WITH TYPED AS (

    SELECT

        RECORD_METADATA:key::STRING
            AS METRIC_KEY,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:metric_window::STRING
            AS METRIC_WINDOW,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_start::STRING
        ) AS WINDOW_START,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_end::STRING
        ) AS WINDOW_END,

        TRY_TO_NUMBER(
            RECORD_CONTENT:transactions_last_1_hour::STRING
        ) AS TRANSACTIONS_LAST_1_HOUR,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:amount_last_1_hour::STRING,
            18,
            2
        ) AS AMOUNT_LAST_1_HOUR,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:average_transaction_amount_1_hour::STRING,
            18,
            2
        ) AS AVERAGE_TRANSACTION_AMOUNT_1_HOUR,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:max_transaction_amount_1_hour::STRING,
            18,
            2
        ) AS MAX_TRANSACTION_AMOUNT_1_HOUR,

        TRY_TO_NUMBER(
            RECORD_CONTENT:approx_unique_merchants_last_1_hour::STRING
        ) AS APPROX_UNIQUE_MERCHANTS_LAST_1_HOUR,

        TRY_TO_NUMBER(
            RECORD_CONTENT:out_of_state_transactions_last_1_hour::STRING
        ) AS OUT_OF_STATE_TRANSACTIONS_LAST_1_HOUR,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:metric_updated_at::STRING
        ) AS METRIC_UPDATED_AT,

        RECORD_CONTENT:metric_type::STRING
            AS METRIC_TYPE,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_CUSTOMER_METRICS_1H

)

SELECT *

FROM TYPED

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY COALESCE(
            METRIC_KEY,
            CUSTOMER_ID
                || '|1h|'
                || TO_VARCHAR(WINDOW_START)
        )

        ORDER BY
            METRIC_UPDATED_AT DESC NULLS LAST,
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;


CREATE OR REPLACE TABLE SILVER_CUSTOMER_METRICS_24H AS

WITH TYPED AS (

    SELECT

        RECORD_METADATA:key::STRING
            AS METRIC_KEY,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:metric_window::STRING
            AS METRIC_WINDOW,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_start::STRING
        ) AS WINDOW_START,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_end::STRING
        ) AS WINDOW_END,

        TRY_TO_NUMBER(
            RECORD_CONTENT:transactions_last_24_hours::STRING
        ) AS TRANSACTIONS_LAST_24_HOURS,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:amount_last_24_hours::STRING,
            18,
            2
        ) AS AMOUNT_LAST_24_HOURS,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:average_transaction_amount_24_hours::STRING,
            18,
            2
        ) AS AVERAGE_TRANSACTION_AMOUNT_24_HOURS,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:max_transaction_amount_24_hours::STRING,
            18,
            2
        ) AS MAX_TRANSACTION_AMOUNT_24_HOURS,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:metric_updated_at::STRING
        ) AS METRIC_UPDATED_AT,

        RECORD_CONTENT:metric_type::STRING
            AS METRIC_TYPE,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_CUSTOMER_METRICS_24H

)

SELECT *

FROM TYPED

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY COALESCE(
            METRIC_KEY,
            CUSTOMER_ID
                || '|24h|'
                || TO_VARCHAR(WINDOW_START)
        )

        ORDER BY
            METRIC_UPDATED_AT DESC NULLS LAST,
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;



CREATE OR REPLACE TABLE SILVER_MERCHANT_METRICS_5M AS

WITH TYPED AS (

    SELECT

        RECORD_METADATA:key::STRING
            AS METRIC_KEY,

        RECORD_CONTENT:merchant_id::STRING
            AS MERCHANT_ID,

        RECORD_CONTENT:metric_window::STRING
            AS METRIC_WINDOW,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_start::STRING
        ) AS WINDOW_START,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:window_end::STRING
        ) AS WINDOW_END,

        TRY_TO_NUMBER(
            RECORD_CONTENT:merchant_transaction_velocity_5_min::STRING
        ) AS MERCHANT_TRANSACTION_VELOCITY_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:merchant_amount_velocity_5_min::STRING,
            18,
            2
        ) AS MERCHANT_AMOUNT_VELOCITY_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:merchant_average_amount_5_min::STRING,
            18,
            2
        ) AS MERCHANT_AVERAGE_AMOUNT_5_MIN,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:merchant_max_amount_5_min::STRING,
            18,
            2
        ) AS MERCHANT_MAX_AMOUNT_5_MIN,

        TRY_TO_NUMBER(
            RECORD_CONTENT:approx_unique_customers_5_min::STRING
        ) AS APPROX_UNIQUE_CUSTOMERS_5_MIN,

        TRY_TO_NUMBER(
            RECORD_CONTENT:high_risk_customer_transactions_5_min::STRING
        ) AS HIGH_RISK_CUSTOMER_TRANSACTIONS_5_MIN,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:metric_updated_at::STRING
        ) AS METRIC_UPDATED_AT,

        RECORD_CONTENT:metric_type::STRING
            AS METRIC_TYPE,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_MERCHANT_METRICS_5M

)

SELECT *

FROM TYPED

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY COALESCE(
            METRIC_KEY,
            MERCHANT_ID
                || '|5m|'
                || TO_VARCHAR(WINDOW_START)
        )

        ORDER BY
            METRIC_UPDATED_AT DESC NULLS LAST,
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;





CREATE OR REPLACE TABLE SILVER_DLQ_EVENTS AS

WITH TYPED AS (

    SELECT

        COALESCE(
            RECORD_CONTENT:dlq_event_id::STRING,
            RECORD_METADATA:key::STRING,
            RECORD_METADATA:topic::STRING
                || ':'
                || RECORD_METADATA:partition::STRING
                || ':'
                || RECORD_METADATA:offset::STRING
        ) AS DLQ_EVENT_ID,

        RECORD_CONTENT:transaction_id::STRING
            AS TRANSACTION_ID,

        RECORD_CONTENT:run_id::STRING
            AS RUN_ID,

        RECORD_CONTENT:pipeline_stage::STRING
            AS PIPELINE_STAGE,

        RECORD_CONTENT:rejection_type::STRING
            AS REJECTION_TYPE,

        RECORD_CONTENT:rejection_reason::STRING
            AS REJECTION_REASON,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:rejected_at::STRING
        ) AS REJECTED_AT,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:merchant_id::STRING
            AS MERCHANT_ID,

        RECORD_CONTENT:raw_payload::STRING
            AS RAW_PAYLOAD,

        RECORD_CONTENT:source_topic::STRING
            AS SOURCE_TOPIC,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_partition::STRING
        )::INTEGER AS SOURCE_PARTITION,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_offset::STRING
        ) AS SOURCE_OFFSET,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_DLQ_EVENTS

)

SELECT *

FROM TYPED

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY DLQ_EVENT_ID

        ORDER BY
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;




CREATE OR REPLACE TABLE SILVER_LATE_TRANSACTIONS AS

WITH TYPED AS (

    SELECT

        RECORD_CONTENT:transaction_id::STRING
            AS TRANSACTION_ID,

        RECORD_CONTENT:run_id::STRING
            AS RUN_ID,

        RECORD_CONTENT:customer_id::STRING
            AS CUSTOMER_ID,

        RECORD_CONTENT:merchant_id::STRING
            AS MERCHANT_ID,

        TRY_TO_DECIMAL(
            RECORD_CONTENT:amount::STRING,
            18,
            2
        ) AS AMOUNT,

        RECORD_CONTENT:currency::STRING
            AS CURRENCY,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:event_time::STRING
        ) AS EVENT_TIME,

        TRY_TO_TIMESTAMP_TZ(
            RECORD_CONTENT:processing_timestamp::STRING
        ) AS PROCESSING_TIMESTAMP,

        TRY_TO_NUMBER(
            RECORD_CONTENT:arrival_lag_seconds::STRING
        ) AS ARRIVAL_LAG_SECONDS,

        RECORD_CONTENT:late_reason::STRING
            AS LATE_REASON,

        TRY_TO_NUMBER(
            RECORD_CONTENT:allowed_lateness_seconds::STRING
        ) AS ALLOWED_LATENESS_SECONDS,

        TRY_TO_BOOLEAN(
            RECORD_CONTENT:historical_reprocessing_eligible::STRING
        ) AS HISTORICAL_REPROCESSING_ELIGIBLE,

        RECORD_CONTENT:source_topic::STRING
            AS SOURCE_TOPIC,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_partition::STRING
        )::INTEGER AS SOURCE_PARTITION,

        TRY_TO_NUMBER(
            RECORD_CONTENT:source_offset::STRING
        ) AS SOURCE_OFFSET,

        RECORD_METADATA:topic::STRING
            AS KAFKA_TOPIC,

        TRY_TO_NUMBER(
            RECORD_METADATA:partition::STRING
        )::INTEGER AS KAFKA_PARTITION,

        TRY_TO_NUMBER(
            RECORD_METADATA:offset::STRING
        ) AS KAFKA_OFFSET,

        TO_TIMESTAMP_LTZ(
            RECORD_METADATA:SnowflakeConnectorPushTime::NUMBER,
            3
        ) AS SNOWFLAKE_INGESTED_AT,

        CURRENT_TIMESTAMP()
            AS SILVER_LOADED_AT

    FROM PAYMENT_INTELLIGENCE.RAW.RAW_LATE_TRANSACTIONS

)

SELECT *

FROM TYPED

WHERE TRANSACTION_ID IS NOT NULL

QUALIFY

    ROW_NUMBER() OVER (

        PARTITION BY TRANSACTION_ID

        ORDER BY
            SNOWFLAKE_INGESTED_AT DESC NULLS LAST,
            KAFKA_OFFSET DESC NULLS LAST

    ) = 1;