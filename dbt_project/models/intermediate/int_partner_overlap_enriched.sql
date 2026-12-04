select
    events.partner_id as partner_a_id,
    segments.partner_id as partner_b_id,
    segments.segment_name,
    events.campaign_id,
    events.user_hash,
    events.revenue_usd,
    events.event_date as window_date
from {{ ref('fct_partner_events_incremental') }} as events
inner join {{ ref('stg_customer_segments') }} as segments
    on events.user_hash = segments.user_hash
   and events.partner_id <> segments.partner_id
