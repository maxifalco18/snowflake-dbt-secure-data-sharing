{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='merge',
        cluster_by=['event_date', 'partner_id'],
        on_schema_change='fail'
    )
}}

select
    event_id,
    partner_id,
    user_hash,
    event_type,
    campaign_id,
    revenue_usd,
    event_ts_utc,
    event_date,
    {{ audit_columns() }}
from {{ ref('stg_partner_events') }}
{% if is_incremental() %}
    where event_ts_utc >= (
        select dateadd(
            day,
            -{{ var('incremental_lookback_days') }},
            coalesce(max(event_ts_utc), '1970-01-01'::timestamp_ntz)
        )
        from {{ this }}
    )
{% endif %}
