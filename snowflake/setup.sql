-- ============================================================
-- REAL-TIME PAYMENT INTELLIGENCE PLATFORM
-- Snowflake bootstrap
-- ============================================================

USE ROLE ACCOUNTADMIN;


-- ============================================================
-- DATABASE
-- ============================================================

CREATE DATABASE IF NOT EXISTS PAYMENT_INTELLIGENCE;


-- ============================================================
-- SCHEMAS
-- ============================================================

CREATE SCHEMA IF NOT EXISTS PAYMENT_INTELLIGENCE.RAW;

CREATE SCHEMA IF NOT EXISTS PAYMENT_INTELLIGENCE.SILVER;

CREATE SCHEMA IF NOT EXISTS PAYMENT_INTELLIGENCE.MARTS;

CREATE SCHEMA IF NOT EXISTS PAYMENT_INTELLIGENCE.MONITORING;


-- ============================================================
-- ANALYTICS WAREHOUSE
--
-- Kafka ingestion itself uses Snowpipe Streaming.
-- This warehouse is for our SQL transformations and queries.
-- ============================================================

CREATE WAREHOUSE IF NOT EXISTS PAYMENT_ANALYTICS_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;


-- ============================================================
-- KAFKA CONNECTOR ROLE
-- ============================================================

CREATE ROLE IF NOT EXISTS PAYMENT_KAFKA_ROLE;


-- The connector needs these privileges DIRECTLY.
-- Snowflake specifically requires direct grants for the
-- connector role.

GRANT USAGE
ON DATABASE PAYMENT_INTELLIGENCE
TO ROLE PAYMENT_KAFKA_ROLE;


GRANT USAGE
ON SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_KAFKA_ROLE;


GRANT CREATE TABLE
ON SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_KAFKA_ROLE;


GRANT CREATE PIPE
ON SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_KAFKA_ROLE;


GRANT CREATE VIEW
ON SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_KAFKA_ROLE;


-- ============================================================
-- SERVICE USER
-- ============================================================

CREATE USER IF NOT EXISTS PAYMENT_KAFKA_USER
    TYPE = SERVICE
    DEFAULT_ROLE = PAYMENT_KAFKA_ROLE
    COMMENT = 'Kafka Connect service user for payment platform';


GRANT ROLE PAYMENT_KAFKA_ROLE
TO USER PAYMENT_KAFKA_USER;


-- ============================================================
-- ANALYTICS ROLE
-- ============================================================

CREATE ROLE IF NOT EXISTS PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON DATABASE PAYMENT_INTELLIGENCE
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON SCHEMA PAYMENT_INTELLIGENCE.SILVER
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON SCHEMA PAYMENT_INTELLIGENCE.MARTS
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON SCHEMA PAYMENT_INTELLIGENCE.MONITORING
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT USAGE
ON WAREHOUSE PAYMENT_ANALYTICS_WH
TO ROLE PAYMENT_ANALYTICS_ROLE;


GRANT SELECT
ON FUTURE TABLES
IN SCHEMA PAYMENT_INTELLIGENCE.RAW
TO ROLE PAYMENT_ANALYTICS_ROLE;