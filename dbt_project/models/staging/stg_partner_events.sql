with source_events as (
    select
        event_id,
        partner_id,
        raw_payload:user_email::varchar(256) as raw_user_email,
        raw_payload:event_type::varchar(64) as event_type,
        raw_payload:campaign_id::varchar(64) as campaign_id,
        coalesce(try_to_number(raw_payload:revenue_usd::varchar, 12, 2), 0.00) as revenue_usd,
        raw_payload:event_ts_utc::timestamp_ntz as event_ts_utc,
        ingested_at_utc
    from {{ source('partner_raw', 'RAW_PARTNER_EVENTS') }}
    qualify row_number() over (partition by event_id order by ingested_at_utc desc) = 1
)

select
    event_id,
    partner_id,
    {{ hash_pii_email('raw_user_email') }} as user_hash,
    event_type,
    campaign_id,
    revenue_usd,
    event_ts_utc,
    date_trunc('day', event_ts_utc)::date as event_date,
    {{ audit_columns() }}
from source_events
