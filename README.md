# Snowflake + dbt Secure Data Sharing & Clean-Room Pipeline

[![CI](https://github.com/maxifalco18/snowflake-dbt-secure-data-sharing/actions/workflows/ci.yml/badge.svg)](https://github.com/maxifalco18/snowflake-dbt-secure-data-sharing/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Snowflake-FF694B?logo=dbt&logoColor=white)

Two companies want to know how many customers they share, and how those customers convert, without handing over their customer lists. This project hashes the emails, joins them inside Snowflake and shares only groups of 50 people or more.

End-to-end reference Data Engineering project demonstrating **Snowflake ingestion pipelines**, **advanced dbt transformations** (incremental merge, Jinja macros, enforced contracts, data tests, dbt docs), and **Clean-Room / Secure Data Sharing governance** (Masking Policies, Row Access Policies, Projection Policies, Aggregation Policies with *k*-anonymity `>= 50`, Secure Views, and Outbound Shares).

## Architecture

```mermaid
flowchart LR
    A["S3 External Stage<br/>(JSONL Events & CSV Segments)"] -->|Snowpipe / COPY INTO| B["Snowflake RAW<br/>(VARIANT + Metadata)"]
    B -->|Stream + Task MERGE| C["Near-real-time copy<br/>(deduplicated, masked email)"]
    B -->|dbt Staging + SHA-256 PII Macro| D["dbt Incremental Fact<br/>(MERGE + 3-Day Lookback)"]
    D --> E["dbt Clean-Room Mart<br/>(Model Contract + k >= 50)"]
    E -->|Only cohorts of 50+ users| F["Secure View<br/>(SV_PARTNER_AUDIENCE_OVERLAP)"]
    F -->|Zero-Copy Outbound SHARE / Reader Account| G["Partner Consumer Account"]
    D -->|Row Access / Projection / Aggregation Policies| H["Internal analysts"]
```

## Key Capabilities Demonstrated

1. **Snowflake Ingestion Pipelines (`snowflake/01_storage_and_ingestion.sql`, `ingestion/`)**
   - AWS S3 `STORAGE INTEGRATION` (IAM role assumption, zero static credentials) & `EXTERNAL STAGE`.
   - Continuous ingestion via **Snowpipe** (`AUTO_INGEST = TRUE`) + idempotent `COPY INTO` (`FORCE = FALSE`).
   - Incremental CDC via **Streams + Tasks** with `QUALIFY ROW_NUMBER()` deduplication and `MERGE INTO`.
2. **Advanced dbt Engineering (`dbt_project/`)**
   - **Incremental Merge Model:** `fct_partner_events_incremental.sql` (`incremental_strategy='merge'`, `unique_key='event_id'`, `on_schema_change='fail'`, 3-day late-arriving lookback).
   - **Reusable Jinja Macros:** salted SHA-256 PII hashing (`hash_pii_email`, the build stops if the salt is missing), audit metadata (`audit_columns`), and prod-only RBAC grants (`grant_select_role`).
   - **Consent:** the latest record per customer decides, so an opt-out always wins over an older opt-in.
   - **Enforced Model Contracts & Testing:** `contract: {enforced: true}`, source `freshness`, generic tests, and singular k-anonymity test (`assert_clean_room_k_anonymity.sql`).
   - **Documentation:** full model/column YAML descriptions ready for `dbt docs generate`.
3. **Governance, Clean-Room Pattern & Secure Data Sharing (`snowflake/02_*.sql`, `03_*.sql`, `04_*.sql`)**
   - **Dynamic Data Masking (`MP_MASK_PII_EMAIL`)** and **Row Access Policy (`RAP_PARTNER_TENANT_ISOLATION`)**.
   - **Projection Policy (`PP_NO_DIRECT_USER_KEY_SELECT`)** preventing direct `SELECT` of hashed join keys.
   - **Aggregation Policy (`AP_CLEAN_ROOM_K50`, `MIN_GROUP_SIZE => 50`, counting distinct users)** + **Secure View** + **Outbound `SHARE`**.

## Local Verification (No Snowflake Account Required)

```bash
pip install -e ".[dev,snowflake]"
ruff check .
pytest -v
```

| Checked in CI | How |
|---|---|
| dbt models | Their SQL is translated from Snowflake to DuckDB and run against small datasets: consent, deduplication, hashing, 50-user threshold, incremental lookback |
| dbt project | `dbt parse`, plus a check that models land in the schemas the Snowflake scripts use |
| End-to-end flow | A DuckDB simulation is loaded twice to confirm that re-runs do not duplicate data |

The scripts in `snowflake/` are not executed in CI: they need a real account.

## Running on a Snowflake Trial Account

Choose the **Enterprise** edition: aggregation policies require it.

1. Replace `<AWS_ACCOUNT_ID>` and `<S3_BUCKET>`, then run `snowflake/01_storage_and_ingestion.sql` and `02_governance_and_policies.sql`.
2. Grant `ROLE_DATA_ENGINEER` to the user that runs dbt.
3. Copy `dbt_project/profiles.yml.example` to `~/.dbt/profiles.yml` and export `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, and `CLEAN_ROOM_PII_SALT`.
4. Build the models:
   ```bash
   cd dbt_project
   dbt build
   dbt docs generate && dbt docs serve
   ```
5. Run `03_secure_sharing_clean_room.sql` and `04_attach_policies.sql`. They come last because they use tables that dbt creates.

## License

[MIT](LICENSE)
