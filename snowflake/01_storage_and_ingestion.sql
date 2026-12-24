-- =============================================================================
-- 01_storage_and_ingestion.sql
-- Purpose: Provision Snowflake compute/storage, AWS S3 external stage, Snowpipe,
--          idempotent COPY INTO patterns, and Streams + Tasks for CDC ingestion.
-- Note:    Replace <AWS_ACCOUNT_ID>, <S3_BUCKET>, and <IAM_ROLE_ARN> via CI/CD
--          variables before executing in a Snowflake account.
-- =============================================================================

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS WH_INGEST_XS
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Dedicated compute for stage ingestion and Snowpipe/Task loads';

CREATE WAREHOUSE IF NOT EXISTS WH_TRANSFORM_S
    WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Dedicated compute for dbt incremental transformations';

CREATE DATABASE IF NOT EXISTS PARTNER_COLLAB_DB;
CREATE SCHEMA IF NOT EXISTS PARTNER_COLLAB_DB.RAW;
CREATE SCHEMA IF NOT EXISTS PARTNER_COLLAB_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS PARTNER_COLLAB_DB.ANALYTICS;
CREATE SCHEMA IF NOT EXISTS PARTNER_COLLAB_DB.CLEAN_ROOM;

-- -----------------------------------------------------------------------------
-- 1. File Format & Storage Integration (S3 -> Snowflake without static keys)
-- -----------------------------------------------------------------------------
USE SCHEMA PARTNER_COLLAB_DB.RAW;

CREATE OR REPLACE FILE FORMAT FF_JSONL_EVENTS
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = FALSE
    COMPRESSION = 'AUTO'
    IGNORE_UTF8_ERRORS = FALSE;

CREATE OR REPLACE FILE FORMAT FF_CSV_SEGMENTS
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL', 'null')
    COMPRESSION = 'AUTO';

-- Storage Integration uses IAM Role assumption (zero hardcoded AWS credentials).
-- Creating integrations and running tasks are account-level privileges.
USE ROLE ACCOUNTADMIN;
CREATE OR REPLACE STORAGE INTEGRATION S3_PARTNER_COLLAB_INT
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<AWS_ACCOUNT_ID>:role/snowflake-partner-ingest-role'
    STORAGE_ALLOWED_LOCATIONS = ('s3://<S3_BUCKET>/partner_events/', 's3://<S3_BUCKET>/customer_segments/');

GRANT USAGE ON INTEGRATION S3_PARTNER_COLLAB_INT TO ROLE SYSADMIN;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;

USE ROLE SYSADMIN;

CREATE OR REPLACE STAGE STG_S3_PARTNER_EVENTS
    STORAGE_INTEGRATION = S3_PARTNER_COLLAB_INT
    URL = 's3://<S3_BUCKET>/partner_events/'
    FILE_FORMAT = FF_JSONL_EVENTS;

CREATE OR REPLACE STAGE STG_S3_CUSTOMER_SEGMENTS
    STORAGE_INTEGRATION = S3_PARTNER_COLLAB_INT
    URL = 's3://<S3_BUCKET>/customer_segments/'
    FILE_FORMAT = FF_CSV_SEGMENTS;

-- -----------------------------------------------------------------------------
-- 2. Raw Landing Tables (Variant + Ingestion Metadata for Lineage & Replay)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS RAW_PARTNER_EVENTS (
    EVENT_ID            VARCHAR(64)     NOT NULL,
    PARTNER_ID          VARCHAR(32)     NOT NULL,
    RAW_PAYLOAD         VARIANT         NOT NULL,
    SOURCE_FILE_NAME    VARCHAR(512)    NOT NULL,
    SOURCE_FILE_ROW_NUM NUMBER(38, 0)   NOT NULL,
    INGESTED_AT_UTC     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW_CUSTOMER_SEGMENTS (
    PARTNER_ID          VARCHAR(32)     NOT NULL,
    CUSTOMER_EMAIL      VARCHAR(256)    NOT NULL,
    SEGMENT_NAME        VARCHAR(64)     NOT NULL,
    CONSENT_OPT_IN      BOOLEAN         NOT NULL,
    UPDATED_AT_UTC      TIMESTAMP_NTZ   NOT NULL,
    SOURCE_FILE_NAME    VARCHAR(512)    NOT NULL,
    INGESTED_AT_UTC     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- 3. Continuous Ingestion via Snowpipe + Idempotent Batch Fallback (COPY INTO)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PIPE PIPE_PARTNER_EVENTS
    AUTO_INGEST = TRUE
    COMMENT = 'Event-driven S3 SQS Snowpipe into RAW_PARTNER_EVENTS'
AS
COPY INTO RAW_PARTNER_EVENTS (
    EVENT_ID,
    PARTNER_ID,
    RAW_PAYLOAD,
    SOURCE_FILE_NAME,
    SOURCE_FILE_ROW_NUM
)
FROM (
    SELECT
        $1:event_id::VARCHAR(64),
        $1:partner_id::VARCHAR(32),
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @STG_S3_PARTNER_EVENTS
)
FILE_FORMAT = (FORMAT_NAME = FF_JSONL_EVENTS)
ON_ERROR = 'SKIP_FILE';

-- Idempotent manual/Airflow batch backfill template (FORCE = FALSE prevents duplicates)
-- COPY INTO RAW_CUSTOMER_SEGMENTS (
--     PARTNER_ID, CUSTOMER_EMAIL, SEGMENT_NAME, CONSENT_OPT_IN, UPDATED_AT_UTC, SOURCE_FILE_NAME
-- )
-- FROM (
--     SELECT $1, $2, $3, $4::BOOLEAN, $5::TIMESTAMP_NTZ, METADATA$FILENAME
--     FROM @STG_S3_CUSTOMER_SEGMENTS
-- )
-- FILE_FORMAT = (FORMAT_NAME = FF_CSV_SEGMENTS)
-- ON_ERROR = 'ABORT_STATEMENT'
-- FORCE = FALSE;

-- -----------------------------------------------------------------------------
-- 4. Incremental CDC Processing via Stream + Serverless/Warehouse Task
-- -----------------------------------------------------------------------------
CREATE OR REPLACE STREAM STRM_RAW_PARTNER_EVENTS
    ON TABLE RAW_PARTNER_EVENTS
    APPEND_ONLY = TRUE
    COMMENT = 'Captures newly landed JSON events for incremental staging merge';

CREATE TABLE IF NOT EXISTS PARTNER_COLLAB_DB.STAGING.PARTNER_EVENTS_DEDUP (
    EVENT_ID            VARCHAR(64)     NOT NULL,
    PARTNER_ID          VARCHAR(32)     NOT NULL,
    USER_EMAIL          VARCHAR(256)    NOT NULL,
    EVENT_TYPE          VARCHAR(64)     NOT NULL,
    CAMPAIGN_ID         VARCHAR(64),
    REVENUE_USD         NUMBER(12, 2),
    EVENT_TS_UTC        TIMESTAMP_NTZ   NOT NULL,
    INGESTED_AT_UTC     TIMESTAMP_NTZ   NOT NULL,
    CONSTRAINT PK_PARTNER_EVENTS_DEDUP PRIMARY KEY (EVENT_ID)
);

CREATE OR REPLACE TASK TSK_MERGE_PARTNER_EVENTS
    WAREHOUSE = WH_INGEST_XS
    SCHEDULE = '5 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('PARTNER_COLLAB_DB.RAW.STRM_RAW_PARTNER_EVENTS')
AS
MERGE INTO PARTNER_COLLAB_DB.STAGING.PARTNER_EVENTS_DEDUP AS tgt
USING (
    SELECT
        EVENT_ID,
        PARTNER_ID,
        LOWER(TRIM(RAW_PAYLOAD:user_email::VARCHAR(256))) AS USER_EMAIL,
        RAW_PAYLOAD:event_type::VARCHAR(64)                AS EVENT_TYPE,
        RAW_PAYLOAD:campaign_id::VARCHAR(64)              AS CAMPAIGN_ID,
        TRY_TO_NUMBER(RAW_PAYLOAD:revenue_usd::VARCHAR, 12, 2) AS REVENUE_USD,
        RAW_PAYLOAD:event_ts_utc::TIMESTAMP_NTZ           AS EVENT_TS_UTC,
        INGESTED_AT_UTC
    FROM PARTNER_COLLAB_DB.RAW.STRM_RAW_PARTNER_EVENTS
    QUALIFY ROW_NUMBER() OVER (PARTITION BY EVENT_ID ORDER BY INGESTED_AT_UTC DESC) = 1
) AS src
ON tgt.EVENT_ID = src.EVENT_ID
WHEN MATCHED AND src.EVENT_TS_UTC >= tgt.EVENT_TS_UTC THEN
    UPDATE SET
        tgt.USER_EMAIL      = src.USER_EMAIL,
        tgt.EVENT_TYPE      = src.EVENT_TYPE,
        tgt.CAMPAIGN_ID     = src.CAMPAIGN_ID,
        tgt.REVENUE_USD     = src.REVENUE_USD,
        tgt.EVENT_TS_UTC    = src.EVENT_TS_UTC,
        tgt.INGESTED_AT_UTC = src.INGESTED_AT_UTC
WHEN NOT MATCHED THEN
    INSERT (EVENT_ID, PARTNER_ID, USER_EMAIL, EVENT_TYPE, CAMPAIGN_ID, REVENUE_USD, EVENT_TS_UTC, INGESTED_AT_UTC)
    VALUES (src.EVENT_ID, src.PARTNER_ID, src.USER_EMAIL, src.EVENT_TYPE, src.CAMPAIGN_ID, src.REVENUE_USD, src.EVENT_TS_UTC, src.INGESTED_AT_UTC);

-- Tasks are created suspended
ALTER TASK TSK_MERGE_PARTNER_EVENTS RESUME;
