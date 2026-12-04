{{
    config(
        materialized='table',
        cluster_by=['window_date', 'partner_a_id']
    )
}}

with cohort_aggregates as (
    select
        partner_a_id,
        partner_b_id,
        segment_name,
        campaign_id,
        window_date,
        count(distinct user_hash) as overlap_users_count,
        round(sum(revenue_usd), 2) as total_conversion_revenue_usd,
        round(avg(nullif(revenue_usd, 0)), 2) as avg_order_value_usd
    from {{ ref('int_partner_overlap_enriched') }}
    group by 1, 2, 3, 4, 5
)

select
    partner_a_id,
    partner_b_id,
    segment_name,
    campaign_id,
    window_date,
    overlap_users_count,
    total_conversion_revenue_usd,
    coalesce(avg_order_value_usd, 0.00) as avg_order_value_usd,
    {{ audit_columns() }}
from cohort_aggregates
where overlap_users_count >= {{ var('clean_room_min_group_size') }}
