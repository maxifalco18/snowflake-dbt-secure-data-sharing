-- =============================================================================
-- 03_secure_sharing_clean_room.sql
-- Purpose: Clean-Room Aggregation Policies (k-anonymity >= 50), Secure Views,
--          Outbound Snowflake Secure Data Sharing, and Reader Account pattern.
-- Run after: dbt build (the secure view reads a table that dbt creates).
-- =============================================================================

USE ROLE SYSADMIN;
USE SCHEMA PARTNER_COLLAB_DB.CLEAN_ROOM;

-- -----------------------------------------------------------------------------
-- 1. Aggregation Policy (Snowflake Clean-Room Building Block: k-anonymity >= 50)
--    Prevents consumers from querying individual rows or small cohorts.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE AGGREGATION POLICY AP_CLEAN_ROOM_K50
    AS () RETURNS AGGREGATION_CONSTRAINT ->
    CASE
        WHEN CURRENT_ROLE() IN ('ROLE_DATA_ENGINEER', 'ACCOUNTADMIN')
            THEN NO_AGGREGATION_CONSTRAINT()
        ELSE AGGREGATION_CONSTRAINT(MIN_GROUP_SIZE => 50)
    END
    COMMENT = 'Enforces minimum group size of 50 entities for partner queries';

-- -----------------------------------------------------------------------------
-- 2. Secure View for Cross-Partner Audience Overlap & Campaign Attribution
--    Hides underlying SQL logic and enforces k-anonymity cohort threshold.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE SECURE VIEW SV_PARTNER_AUDIENCE_OVERLAP AS
SELECT
    PARTNER_A_ID,
    PARTNER_B_ID,
    SEGMENT_NAME,
    CAMPAIGN_ID,
    OVERLAP_USERS_COUNT,
    TOTAL_CONVERSION_REVENUE_USD,
    AVG_ORDER_VALUE_USD,
    WINDOW_DATE
FROM PARTNER_COLLAB_DB.ANALYTICS.MART_CLEAN_ROOM_AUDIENCE_OVERLAP
WHERE OVERLAP_USERS_COUNT >= 50;

-- The aggregation policy belongs on the user-level fact table (04_attach_policies.sql):
-- each row of the mart is already a cohort of at least 50 users.

-- -----------------------------------------------------------------------------
-- 3. Outbound Snowflake Secure Data Sharing (Zero-Copy Cross-Account Share)
-- -----------------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE SHARE IF NOT EXISTS SHARE_PARTNER_CLEAN_ROOM
    COMMENT = 'Zero-copy Secure Share exposing privacy-preserving audience overlap';

GRANT USAGE ON DATABASE PARTNER_COLLAB_DB TO SHARE SHARE_PARTNER_CLEAN_ROOM;
GRANT USAGE ON SCHEMA PARTNER_COLLAB_DB.CLEAN_ROOM TO SHARE SHARE_PARTNER_CLEAN_ROOM;
GRANT SELECT ON VIEW PARTNER_COLLAB_DB.CLEAN_ROOM.SV_PARTNER_AUDIENCE_OVERLAP
    TO SHARE SHARE_PARTNER_CLEAN_ROOM;

-- Authorize consumer Snowflake account (replace <ORG_NAME>.<CONSUMER_ACCOUNT>)
-- ALTER SHARE SHARE_PARTNER_CLEAN_ROOM ADD ACCOUNTS = <ORG_NAME>.<CONSUMER_ACCOUNT>;

-- -----------------------------------------------------------------------------
-- 4. Optional Reader Account Pattern (for partners without Snowflake)
-- -----------------------------------------------------------------------------
-- CREATE MANAGED ACCOUNT READER_PARTNER_ALPHA
--     ADMIN_NAME = 'partner_alpha_admin'
--     ADMIN_PASSWORD = '<REDACTED_SECRET_FROM_VAULT>'
--     TYPE = READER;
-- ALTER SHARE SHARE_PARTNER_CLEAN_ROOM ADD ACCOUNTS = READER_PARTNER_ALPHA;
