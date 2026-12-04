-- Singular data quality test: fails if any cohort below the k-anonymity threshold leaks.
select
    partner_a_id,
    partner_b_id,
    segment_name,
    window_date,
    overlap_users_count
from {{ ref('mart_clean_room_audience_overlap') }}
where overlap_users_count < {{ var('clean_room_min_group_size') }}
