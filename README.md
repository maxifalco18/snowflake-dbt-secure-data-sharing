# Snowflake + dbt Secure Data Sharing & Clean-Room Pipeline

End-to-end reference Data Engineering project demonstrating **Snowflake ingestion pipelines**, **advanced dbt transformations** (incremental merge, Jinja macros, enforced contracts, data tests, dbt docs), and **Clean-Room / Secure Data Sharing governance** (Masking Policies, Row Access Policies, Projection Policies, Aggregation Policies with *k*-anonymity `>= 50`, Secure Views, and Outbound Shares).

## Architecture

```mermaid
flowchart LR
    A["S3 External Stage<br/>(JSONL Events & CSV Segments)"] -->|Snowpipe / COPY INTO| B["Snowflake RAW<br/>(VARIANT + Metadata)"]
    B -->|Stream + Task MERGE| C["Snowflake STAGING<br/>(Deduplicated)"]
    C -->|dbt Staging + SHA-256 PII Macro| D["dbt Incremental Fact<br/>(MERGE + 3-Day Lookback)"]
    D --> E["dbt Clean-Room Mart<br/>(Model Contract + k >= 50)"]
    E -->|Masking / Row / Projection / Aggregation Policies| F["Secure View<br/>(SV_PARTNER_AUDIENCE_OVERLAP)"]
    F -->|Zero-Copy Outbound SHARE / Reader Account| G["Partner Consumer Account"]
```

## Key Capabilities Demonstrated

1. **Snowflake Ingestion Pipelines (`snowflake/01_storage_and_ingestion.sql`, `ingestion/`)**
   - AWS S3 `STORAGE INTEGRATION` (IAM role assumption, zero static credentials) & `EXTERNAL STAGE`.
   - Continuous ingestion via **Snowpipe** (`AUTO_INGEST = TRUE`) + idempotent `COPY INTO` (`FORCE = FALSE`).
   - Incremental CDC via **Streams + Tasks** with `QUALIFY ROW_NUMBER()` deduplication and `MERGE INTO`.
2. **Advanced dbt Engineering (`dbt_project/`)**
   - **Incremental Merge Model:** `fct_partner_events_incremental.sql` (`incremental_strategy='merge'`, `unique_key='event_id'`, `on_schema_change='fail'`, 3-day late-arriving lookback).
   - **Reusable Jinja Macros:** salted SHA-256 PII hashing (`hash_pii_email`), audit metadata (`audit_columns`), and prod-only RBAC grants (`grant_select_role`).
   - **Enforced Model Contracts & Testing:** `contract: {enforced: true}`, source `freshness`, generic tests, and singular k-anonymity test (`assert_clean_room_k_anonymity.sql`).
   - **Documentation:** full model/column YAML descriptions ready for `dbt docs generate`.
3. **Governance, Clean-Room Pattern & Secure Data Sharing (`snowflake/02_*.sql`, `03_*.sql`)**
   - **Dynamic Data Masking (`MP_MASK_PII_EMAIL`)** and **Row Access Policy (`RAP_PARTNER_TENANT_ISOLATION`)**.
   - **Projection Policy (`PP_NO_DIRECT_USER_KEY_SELECT`)** preventing direct `SELECT` of hashed join keys.
   - **Aggregation Policy (`AP_CLEAN_ROOM_K50`, `MIN_GROUP_SIZE => 50`)** + **Secure View** + **Outbound `SHARE`**.

## Local Verification (No Snowflake Account Required)

Run the offline DuckDB Clean-Room simulation, YAML/Jinja contract checks, and Python linting:

```bash
ruff check .
pytest -v
```

## Running on a Snowflake Trial Account

1. Execute `snowflake/01_storage_and_ingestion.sql`, `02_governance_and_policies.sql`, and `03_secure_sharing_clean_room.sql` (substituting `<AWS_ACCOUNT_ID>`, `<S3_BUCKET>`, and `<CONSUMER_ACCOUNT>`).
2. Copy `dbt_project/profiles.yml.example` to `~/.dbt/profiles.yml` and export `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, and `CLEAN_ROOM_PII_SALT`.
3. Run:
   ```bash
   cd dbt_project
   dbt deps
   dbt build
   dbt docs generate && dbt docs serve
   ```
