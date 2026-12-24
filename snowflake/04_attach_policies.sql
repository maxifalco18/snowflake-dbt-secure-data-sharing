-- =============================================================================
-- 04_attach_policies.sql
-- Purpose: Attach row access, projection and aggregation policies to the
--          user-level fact table that dbt creates.
-- Run after: dbt build and 03_secure_sharing_clean_room.sql. Run it again after
--            "dbt build --full-refresh": recreating the table drops its policies.
-- =============================================================================

USE ROLE ACCOUNTADMIN;

-- Each account only sees the partners listed in PARTNER_ACCOUNT_MAPPING
ALTER TABLE PARTNER_COLLAB_DB.ANALYTICS.FCT_PARTNER_EVENTS_INCREMENTAL
    ADD ROW ACCESS POLICY PARTNER_COLLAB_DB.ANALYTICS.RAP_PARTNER_TENANT_ISOLATION
    ON (PARTNER_ID);

-- The hashed key can be joined on, but not selected
ALTER TABLE PARTNER_COLLAB_DB.ANALYTICS.FCT_PARTNER_EVENTS_INCREMENTAL
    MODIFY COLUMN USER_HASH
    SET PROJECTION POLICY PARTNER_COLLAB_DB.ANALYTICS.PP_NO_DIRECT_USER_KEY_SELECT;

-- ENTITY KEY makes MIN_GROUP_SIZE count distinct users instead of rows
ALTER TABLE PARTNER_COLLAB_DB.ANALYTICS.FCT_PARTNER_EVENTS_INCREMENTAL
    SET AGGREGATION POLICY PARTNER_COLLAB_DB.CLEAN_ROOM.AP_CLEAN_ROOM_K50
    ENTITY KEY (USER_HASH);
