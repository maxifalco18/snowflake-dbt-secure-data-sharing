-- =============================================================================
-- 02_governance_and_policies.sql
-- Purpose: Least-privilege RBAC, Dynamic Data Masking (PII protection),
--          Row Access Policies (multi-tenant partner isolation), and
--          Projection Policies for Clean-Room compliance.
-- =============================================================================

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS ROLE_DATA_ENGINEER;
CREATE ROLE IF NOT EXISTS ROLE_ANALYST_INTERNAL;
CREATE ROLE IF NOT EXISTS ROLE_PARTNER_CONSUMER;

-- Role hierarchy
GRANT ROLE ROLE_ANALYST_INTERNAL TO ROLE ROLE_DATA_ENGINEER;
GRANT ROLE ROLE_DATA_ENGINEER TO ROLE SYSADMIN;

USE ROLE ACCOUNTADMIN;

GRANT USAGE ON DATABASE PARTNER_COLLAB_DB TO ROLE ROLE_DATA_ENGINEER;
GRANT USAGE ON ALL SCHEMAS IN DATABASE PARTNER_COLLAB_DB TO ROLE ROLE_DATA_ENGINEER;

-- What dbt needs to read RAW and build STAGING and ANALYTICS
GRANT USAGE ON WAREHOUSE WH_TRANSFORM_S TO ROLE ROLE_DATA_ENGINEER;
GRANT SELECT ON ALL TABLES IN SCHEMA PARTNER_COLLAB_DB.RAW TO ROLE ROLE_DATA_ENGINEER;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA PARTNER_COLLAB_DB.STAGING TO ROLE ROLE_DATA_ENGINEER;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA PARTNER_COLLAB_DB.ANALYTICS TO ROLE ROLE_DATA_ENGINEER;

GRANT USAGE ON DATABASE PARTNER_COLLAB_DB TO ROLE ROLE_ANALYST_INTERNAL;
GRANT USAGE ON SCHEMA PARTNER_COLLAB_DB.ANALYTICS TO ROLE ROLE_ANALYST_INTERNAL;
GRANT USAGE ON SCHEMA PARTNER_COLLAB_DB.CLEAN_ROOM TO ROLE ROLE_PARTNER_CONSUMER;

-- -----------------------------------------------------------------------------
-- 1. Dynamic Data Masking Policy (protects raw PII outside engineering role)
-- -----------------------------------------------------------------------------
USE SCHEMA PARTNER_COLLAB_DB.ANALYTICS;

CREATE OR REPLACE MASKING POLICY MP_MASK_PII_EMAIL
    AS (val VARCHAR) RETURNS VARCHAR ->
    CASE
        WHEN CURRENT_ROLE() IN ('ROLE_DATA_ENGINEER', 'ACCOUNTADMIN') THEN val
        WHEN val IS NULL THEN NULL
        ELSE CONCAT('***@', SPLIT_PART(val, '@', 2))
    END
    COMMENT = 'Masks user email local-part for non-engineering roles';

-- -----------------------------------------------------------------------------
-- 2. Row Access Policy (enforces multi-tenant isolation per partner/account)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PARTNER_COLLAB_DB.ANALYTICS.PARTNER_ACCOUNT_MAPPING (
    SNOWFLAKE_ACCOUNT_LOCATOR VARCHAR(64) NOT NULL,
    AUTHORIZED_PARTNER_ID     VARCHAR(32) NOT NULL,
    PRIMARY KEY (SNOWFLAKE_ACCOUNT_LOCATOR, AUTHORIZED_PARTNER_ID)
);

CREATE OR REPLACE ROW ACCESS POLICY RAP_PARTNER_TENANT_ISOLATION
    AS (partner_id VARCHAR) RETURNS BOOLEAN ->
    CURRENT_ROLE() IN ('ROLE_DATA_ENGINEER', 'ACCOUNTADMIN')
    OR EXISTS (
        SELECT 1
        FROM PARTNER_COLLAB_DB.ANALYTICS.PARTNER_ACCOUNT_MAPPING m
        WHERE m.SNOWFLAKE_ACCOUNT_LOCATOR = CURRENT_ACCOUNT()
          AND m.AUTHORIZED_PARTNER_ID = partner_id
    );

-- -----------------------------------------------------------------------------
-- 3. Projection Policy (prevents direct SELECT of join key in Clean Room)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROJECTION POLICY PP_NO_DIRECT_USER_KEY_SELECT
    AS () RETURNS PROJECTION_CONSTRAINT ->
    CASE
        WHEN CURRENT_ROLE() IN ('ROLE_DATA_ENGINEER', 'ACCOUNTADMIN')
            THEN PROJECTION_CONSTRAINT(ALLOW => TRUE)
        ELSE PROJECTION_CONSTRAINT(ALLOW => FALSE)
    END
    COMMENT = 'Allows joining/grouping on hashed user key without projecting raw values';

-- Raw emails exist from script 01, so they are masked right away.
-- Policies on dbt tables are attached in 04_attach_policies.sql, after dbt build.
ALTER TABLE PARTNER_COLLAB_DB.RAW.RAW_CUSTOMER_SEGMENTS
    MODIFY COLUMN CUSTOMER_EMAIL SET MASKING POLICY MP_MASK_PII_EMAIL;
ALTER TABLE PARTNER_COLLAB_DB.STAGING.PARTNER_EVENTS_DEDUP
    MODIFY COLUMN USER_EMAIL SET MASKING POLICY MP_MASK_PII_EMAIL;
