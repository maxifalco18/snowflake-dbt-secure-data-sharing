-- Keep the latest record first and filter consent afterwards: filtering before the
-- window would bring back an older opt-in for a customer who has since opted out.
with latest_segments as (
    select
        partner_id,
        customer_email,
        segment_name,
        consent_opt_in,
        updated_at_utc,
        ingested_at_utc
    from {{ source('partner_raw', 'RAW_CUSTOMER_SEGMENTS') }}
    qualify row_number() over (
        partition by partner_id, lower(trim(customer_email)), segment_name
        order by updated_at_utc desc, ingested_at_utc desc
    ) = 1
)

select
    partner_id,
    {{ hash_pii_email('customer_email') }} as user_hash,
    segment_name,
    consent_opt_in,
    updated_at_utc,
    {{ audit_columns() }}
from latest_segments
where consent_opt_in = true
